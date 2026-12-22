"""resources/compute_mode.py: compute_mode picks the twin job folders, and the app keeps
no binding to a job that was not deployed."""

import os
import sys
from pathlib import Path

import pytest
import yaml

# conftest.py stubs the whole `databricks` package with a MagicMock; import the real
# databricks.bundles under it, then restore the stub so other tests are unaffected.
_stub = sys.modules.pop("databricks", None)
try:
    pytest.importorskip("databricks.bundles")
    from databricks.bundles.apps import App
    from databricks.bundles.core import Bundle

    from resources import compute_mode as cm
finally:
    if _stub is not None:
        sys.modules["databricks"] = _stub

ROOT = Path(__file__).resolve().parents[1]


def _bundle(mode):
    return Bundle(target="dev", variables={"compute_mode": mode})


def _keys(folder):
    return {k for k, _, _ in cm._jobs_in(folder)}


def _app():
    doc = yaml.safe_load((ROOT / "resources" / "apps" / "dbxmetagen_app.yml").read_text())
    return App.from_dict(doc["resources"]["apps"]["dbxmetagen_app"])


def test_twin_folders_are_disjoint_from_main_and_each_other():
    main = _keys("main")
    assert main and _keys("classic") and _keys("serverless")
    assert not (main & _keys("classic")) and not (main & _keys("serverless"))
    assert not (_keys("classic") & _keys("serverless"))


@pytest.mark.parametrize("mode", ["serverless", "classic", "all"])
def test_loader_adds_only_the_chosen_folders_with_rebased_paths(mode):
    jobs = cm.load_compute_jobs(_bundle(mode)).jobs
    expected = set().union(*(_keys(f) for f in cm.FOLDERS_BY_MODE[mode]))
    assert set(jobs) == expected
    for key, job in jobs.items():
        for task in job.tasks:
            nb = task.notebook_task.notebook_path if task.notebook_task else None
            if nb:
                assert not nb.startswith("../"), (key, nb)
                assert (ROOT / f"{nb}.py").exists() or (ROOT / nb).exists(), (key, nb)


def test_invalid_mode_fails_fast():
    with pytest.raises(ValueError, match="compute_mode"):
        cm.load_compute_jobs(_bundle("gpu"))


@pytest.mark.parametrize("mode", ["serverless", "classic", "all"])
def test_app_binds_exactly_the_deployed_jobs(mode):
    app = cm.drop_unloaded_job_bindings.function(_bundle(mode), _app())
    deployed = _keys("main") | set(cm.load_compute_jobs(_bundle(mode)).jobs)
    bound = {r.job.id.path.split(".")[2] for r in app.resources if r.job}
    assert bound <= deployed
    names = {r.name for r in app.resources}
    assert all(e.value_from in names for e in app.config.env if e.value_from)
    for folder in cm.FOLDERS_BY_MODE[mode]:
        # every deployed twin job is still bound (not over-pruned)
        assert _keys(folder) <= bound, folder


def test_rebase_resolves_from_the_yaml_folder():
    yaml_dir = ROOT / "resources" / "jobs" / "classic"
    assert cm._rebase({"p": ["../../../dist/*.whl"], "x": "keep"}, yaml_dir) == {
        "p": [os.path.join("dist", "*.whl")],
        "x": "keep",
    }

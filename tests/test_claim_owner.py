"""Claim owner (task_id) resolution and the apply_ddl concurrency warning."""

import json
import pathlib
from unittest.mock import MagicMock, patch

import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
OWNER = '{{job.run_id}}_{{task.name}}'


def _dbutils(context):
    d = MagicMock()
    d.notebook.entry_point.getDbutils().notebook().getContext().safeToJson.return_value = json.dumps(context)
    return d


class TestGetTaskId:
    def setup_method(self):
        from dbxmetagen.databricks_utils import get_task_id

        self.get = get_task_id

    def test_task_owner_parameter_wins(self):
        d = _dbutils({"tags": {"taskRunId": "999"}})
        assert self.get(d, task_owner="123_generate_pi") == "123_generate_pi"

    def test_unresolved_template_is_ignored(self):
        # an interactive run shows the literal reference; it must not become a shared owner
        d = _dbutils({"tags": {}, "attributes": {"currentRunId": "555"}})
        assert self.get(d, task_owner=OWNER) == "555"

    def test_current_runtimes_use_attributes(self):
        # observed on DBR 17.3 ML and serverless: tags empty, run ids under attributes
        d = _dbutils({"tags": {}, "attributes": {"currentRunId": "713273850505531"}})
        assert self.get(d) == "713273850505531"

    def test_attributes_parent_run_fallback(self):
        d = _dbutils({"tags": {}, "attributes": {"multitaskParentRunId": "42"}})
        assert self.get(d) == "42_interactive"

    def test_interactive_without_ids_is_none(self):
        assert self.get(_dbutils({"tags": {}, "attributes": {"user": "u@example.com"}})) is None
        assert self.get(None) is None


def _generate_tasks():
    for path in sorted((ROOT / "resources" / "jobs").glob("*.job.yml")):
        data = yaml.safe_load(path.read_text())
        for jk, job in (data.get("resources", {}).get("jobs", {}) or {}).items():
            tasks = [t for t in job.get("tasks", []) if str((t.get("notebook_task") or {})
                     .get("notebook_path", "")).endswith("generate_metadata.py")]
            yield path.name, jk, tasks


def test_every_generate_task_passes_task_owner():
    missing = [f"{f}:{t['task_key']}" for f, _, tasks in _generate_tasks() for t in tasks
               if (t["notebook_task"].get("base_parameters") or {}).get("task_owner") != OWNER]
    assert not missing, missing


def test_concurrent_mode_jobs_flag_concurrency():
    for fname, jk, tasks in _generate_tasks():
        deps = [tuple(sorted(d["task_key"] for d in t.get("depends_on", []) or [])) for t in tasks]
        concurrent = len(deps) != len(set(deps))
        flags = {(t["notebook_task"].get("base_parameters") or {}).get("concurrent_modes") for t in tasks}
        if concurrent:
            assert flags == {"true"}, f"{fname}: multi-mode job must set concurrent_modes on every generate task"
        else:
            assert flags <= {None, "false"}, f"{fname}: single-mode job must not set concurrent_modes"


class TestApplyDdlGuard:
    def _run_main(self, **cfg):
        from dbxmetagen import main as m

        kwargs = dict(catalog_name="c", schema_name="s", table_names="c.s.t", skip_yaml_loading=True,
                      mode="comment", incremental=False, **cfg)
        with patch.object(m, "SparkSession"), patch.object(m, "get_dbr_version", return_value=None), \
             patch.object(m, "setup_benchmarking", return_value=None), \
             patch.object(m, "setup_mode_dependencies"), patch.object(m, "setup_environment"), \
             patch.object(m, "initialize_infrastructure"), patch.object(m, "generate_and_persist_metadata"), \
             patch.object(m, "grant_permissions_on_created_objects"), patch.object(m, "cleanup_resources"):
            m.main(kwargs)

    def test_apply_ddl_with_task_id_no_longer_raises(self):
        self._run_main(apply_ddl="true", task_id="123_generate_metadata", allow_manual_override=False)

    def test_concurrent_modes_warns_but_runs(self, capsys):
        self._run_main(apply_ddl="true", task_id="1_generate_pi", concurrent_modes="true",
                       allow_manual_override=False)
        assert "runs several modes concurrently" in capsys.readouterr().out

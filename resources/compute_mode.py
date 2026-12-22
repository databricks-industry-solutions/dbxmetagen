"""Python for DABs: deploy the classic and/or serverless job set chosen by var.compute_mode.

resources/jobs/main/ is always included as plain YAML (databricks.yml `include`). The
twin job sets in resources/jobs/classic/ and resources/jobs/serverless/ are NOT in
`include`; this loader reads the chosen folder(s) and adds their jobs. Python mutators
can modify resources but not add or remove them, which is why the folders are loaded
here instead of filtered out later.

The app mutator then drops the app's job bindings (resources + config.env value_from)
for the job set that was not loaded, so no ${resources.jobs.<missing>.id} dangles.
"""

import os
from dataclasses import replace
from pathlib import Path

import yaml
from databricks.bundles.apps import App
from databricks.bundles.core import Bundle, Location, Resources, Variable, app_mutator, variables
from databricks.bundles.jobs import Job

JOBS_DIR = Path(__file__).parent / "jobs"
BUNDLE_ROOT = JOBS_DIR.parent.parent
FOLDERS_BY_MODE = {
    "serverless": ("serverless",),
    "classic": ("classic",),
    "all": ("classic", "serverless"),
}


@variables
class Variables:
    compute_mode: Variable[str]


def _folders(bundle: Bundle) -> tuple[str, ...]:
    mode = str(bundle.resolve_variable(Variables.compute_mode)).strip().lower()
    if mode not in FOLDERS_BY_MODE:
        raise ValueError(
            f"compute_mode must be one of {sorted(FOLDERS_BY_MODE)}, got {mode!r}"
        )
    return FOLDERS_BY_MODE[mode]


def _jobs_in(folder: str):
    """Yield (job_key, spec_dict, yaml_path) for every job defined in a jobs folder."""
    for path in sorted((JOBS_DIR / folder).glob("*.yml")):
        doc = yaml.safe_load(path.read_text()) or {}
        for key, spec in ((doc.get("resources") or {}).get("jobs") or {}).items():
            yield key, spec, path


def _rebase(value, yaml_dir: Path):
    """Rewrite ../-relative paths from the YAML file's folder to the bundle root.

    The CLI resolves relative paths of Python-loaded resources against the bundle root,
    not the source YAML file (verified on CLI 1.31: ../../../notebooks/x.py from
    resources/jobs/classic/ resolved outside the bundle). Every relative path in these
    job files starts with "../", so only those strings are rewritten.
    """
    if isinstance(value, dict):
        return {k: _rebase(v, yaml_dir) for k, v in value.items()}
    if isinstance(value, list):
        return [_rebase(v, yaml_dir) for v in value]
    if isinstance(value, str) and value.startswith("../"):
        return os.path.relpath(os.path.normpath(yaml_dir / value), BUNDLE_ROOT)
    return value


def load_compute_jobs(bundle: Bundle) -> Resources:
    resources = Resources()
    for folder in _folders(bundle):
        for key, spec, path in _jobs_in(folder):
            job = Job.from_dict(_rebase(spec, path.parent))
            resources.add_job(key, job, location=Location(file=str(path)))
    return resources


@app_mutator
def drop_unloaded_job_bindings(bundle: Bundle, app: App) -> App:
    """Remove the app's bindings to twin jobs that compute_mode did not deploy.

    resources/apps/dbxmetagen_app.yml binds every classic AND serverless job (an app
    resource plus a *_JOB_ID env var with value_from). For the folder(s) not loaded by
    load_compute_jobs, this drops each app resource whose job id references one of
    those jobs, and every config.env entry whose value_from points at a dropped
    resource, so no ${resources.jobs.<missing>.id} is left to fail at deploy. In "all"
    mode nothing is excluded and the app is returned unchanged.
    """
    loaded = set(_folders(bundle))
    excluded = {
        f"resources.jobs.{key}.id"
        for folder in FOLDERS_BY_MODE["all"]
        if folder not in loaded
        for key, _, _ in _jobs_in(folder)
    }
    if not excluded:
        return app
    dropped = {r.name for r in app.resources if r.job and getattr(r.job.id, "path", None) in excluded}
    if not dropped:
        return app
    env = [e for e in app.config.env if e.value_from not in dropped] if app.config else None
    return replace(
        app,
        resources=[r for r in app.resources if r.name not in dropped],
        config=replace(app.config, env=env) if app.config else app.config,
    )

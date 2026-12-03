"""run_job forwards ontology_bundle='none' as-is and never probes the Volume for it.

App-side test (heavy api_server import): ignored by the core suite via pyproject addopts and
run in its own process by run_tests.sh, like test_cc_resolve.py.
"""

import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "apps", "dbxmetagen-app", "app"))
api_server = pytest.importorskip("api_server")


@pytest.fixture
def ws(monkeypatch):
    client = MagicMock()
    client.jobs.run_now.return_value = MagicMock(run_id=7)
    monkeypatch.setattr(api_server, "get_workspace_client", lambda: client)
    monkeypatch.setattr(api_server, "invalidate_query_caches", lambda: None)
    probes = []
    monkeypatch.setattr(api_server, "_load_bundle_from_volume", lambda k: probes.append(k) or {"x": 1})
    return client, probes


def _params(client):
    return client.jobs.run_now.call_args.kwargs["job_parameters"]


@pytest.mark.parametrize("bundle", ["none", "off"])
def test_disabled_bundle_forwarded_without_config_path(ws, bundle):
    client, probes = ws
    api_server.run_job(api_server.JobRunRequest(job_id=1, ontology_bundle=bundle))
    params = _params(client)
    assert params["ontology_bundle"] == bundle
    assert "ontology_config_path" not in params
    assert probes == []


def test_named_bundle_still_probes_volume(ws):
    client, probes = ws
    api_server.run_job(api_server.JobRunRequest(job_id=1, ontology_bundle="my_onto"))
    assert probes == ["my_onto"]
    assert _params(client)["ontology_config_path"].endswith("/my_onto.yaml")


@pytest.mark.parametrize("name", ["none", "OFF"])
def test_reserved_names_rejected_as_bundle_keys(name):
    with pytest.raises(api_server.HTTPException):
        api_server._check_bundle_key(name)

"""App-side Deployment registry + launch (heavy api_server import: separate process, see
run_tests.sh). Every SQL helper is monkeypatched."""

import os
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "apps", "dbxmetagen-app", "app"))
api_server = pytest.importorskip("api_server")
from dbxmetagen.deployments import Deployment  # noqa: E402


@pytest.fixture
def env(monkeypatch):
    client = MagicMock()
    client.jobs.run_now.return_value = MagicMock(run_id=99)
    monkeypatch.setattr(api_server, "get_workspace_client", lambda: client)
    monkeypatch.setattr(api_server, "invalidate_query_caches", lambda: None)
    monkeypatch.setattr(api_server, "_load_bundle_from_volume", lambda k: None)
    monkeypatch.setattr(api_server, "_job_param_names", lambda ws, j: set())
    recorded = []
    monkeypatch.setattr(api_server, "_record_deployment_run", lambda r, j, s: recorded.append((r, j, s)))
    state = {"deps": [Deployment("d1", "Commercial", ["c.sales.*"], ontology_bundle="none",
                                 output_catalog="c", output_schema="comm_meta")],
             "tables": ["c.sales.orders", "c.sales.items"]}
    monkeypatch.setattr(api_server, "_load_deployments",
                        lambda active_only=True, create_if_missing=True: state["deps"])
    api_server._invalidate_registry_cache()
    monkeypatch.setattr(api_server, "_resolve_deployment_tables", lambda pats: state["tables"])
    return client, recorded, state


def _params(client):
    return client.jobs.run_now.call_args.kwargs["job_parameters"]


def test_launch_uses_registry_values_not_client_values(env):
    client, recorded, _ = env
    out = api_server.run_job(api_server.JobRunRequest(
        job_id=5, deployment_id="d1", catalog_name="evil", schema_name="evil", table_names="x.y.z",
        ontology_bundle="healthcare", extra_params={"schema_name": "evil2"}))
    p = _params(client)
    assert (p["catalog_name"], p["schema_name"]) == ("c", "comm_meta")
    assert p["table_names"] == "c.sales.items,c.sales.orders"
    assert p["ontology_bundle"] == "none"
    assert out["output_fq"] == "c.comm_meta" and out["is_home"] is False
    assert recorded and recorded[0][0] == 99


def test_empty_scope_refused_and_never_forwarded(env):
    client, _, state = env
    state["tables"] = []
    with pytest.raises(api_server.HTTPException) as e:
        api_server.run_job(api_server.JobRunRequest(job_id=5, deployment_id="d1"))
    assert e.value.status_code == 400
    client.jobs.run_now.assert_not_called()


def test_lakebase_sync_refused_for_non_home(env):
    client, _, _ = env
    with pytest.raises(api_server.HTTPException) as e:
        api_server.run_job(api_server.JobRunRequest(job_name="_sync_graph_lakebase", job_id=7, deployment_id="d1"))
    assert e.value.status_code == 400
    client.jobs.run_now.assert_not_called()


def test_unknown_deployment_404(env):
    with pytest.raises(api_server.HTTPException) as e:
        api_server.run_job(api_server.JobRunRequest(job_id=5, deployment_id="nope"))
    assert e.value.status_code == 404


def test_registry_uses_home_accessor_not_contextual_fq():
    import inspect
    for fn in (api_server._ensure_deployment_tables_sql, api_server._load_deployments,
               api_server.upsert_deployment, api_server.deactivate_deployment,
               api_server._record_deployment_run):
        src = inspect.getsource(fn)
        assert "_home_fq(" in src and " fq(" not in src.replace("_home_fq(", ""), fn.__name__


def test_upsert_rejects_invalid_with_400(env, monkeypatch):
    monkeypatch.setattr(api_server, "_schema_ontology_bundles", lambda c, s: set())
    monkeypatch.setattr(api_server, "_known_bundle_keys", lambda: {"general"})
    monkeypatch.setattr(api_server, "execute_sql", lambda *a, **k: [])
    with pytest.raises(api_server.HTTPException) as e:
        api_server.upsert_deployment(api_server.DeploymentRequest(
            name="Other", table_patterns=["c.sales.orders"], output_catalog="c", output_schema="x"))
    assert e.value.status_code == 400
    assert any("overlap" in m for m in e.value.detail["errors"])


def test_genie_bundle_comes_from_owning_deployment(env, monkeypatch):
    api_server._GENIE_BUNDLE_CACHE.clear()
    assert api_server._genie_bundle_for("c", "comm_meta") == "none"
    assert api_server._genie_bundle_for("c", "elsewhere") is None
    import inspect, re
    src = inspect.getsource(api_server)
    assert not re.search(r"GenieContextAssembler\(ws, wh, \w+, \w+\)", src)


def test_job_name_match_prefers_exact_and_longest():
    known = {"full_analytics_pipeline": 1, "full_analytics_pipeline_serverless": 2,
             "kb_enriched_modes": 3, "kb_enriched_serverless": 4, "sync_graph_lakebase": 5}
    m = api_server._match_known_job
    assert m("_full_analytics_pipeline_serverless", known) == 2
    assert m("_full_analytics_pipeline", known) == 1
    assert m("_kb_enriched_serverless_job", known) == 4
    assert m("_kb_enriched_modes_job", known) == 3
    assert m("sync_graph_lakebase", known) == 5
    assert m("nothing_like_it", known) is None


# ---- per-request output target ------------------------------------------------------------

import exec_context as _xc  # noqa: E402

_CTX_C = _xc.ExecutionContext(catalog="c", schema="comm_meta", deployment_id="d1", revision=1,
                              ontology_bundle="none")


@pytest.fixture
def in_c():
    tok = _xc.set_context(_CTX_C)
    yield _CTX_C
    _xc.reset_context(tok)


def test_fq_routes_output_vs_home(in_c):
    assert api_server.fq("table_knowledge_base") == "`c`.`comm_meta`.`table_knowledge_base`"
    assert api_server.fq("customer_context") == f"`{api_server.CATALOG}`.`{api_server.SCHEMA}`.`customer_context`"
    assert api_server._home_fq("dbxmetagen_deployments").startswith(f"{api_server.CATALOG}.{api_server.SCHEMA}.")


def test_context_resolution_order(env, monkeypatch):
    _, _, state = env
    monkeypatch.setattr(api_server, "_registry_snapshot", lambda force=False: state["deps"])
    ctx = api_server._context_for("d1")
    assert (ctx.catalog, ctx.schema, ctx.deployment_id) == ("c", "comm_meta", "d1")
    with pytest.raises(ValueError):
        api_server._context_for("no-such-id")
    # no id and no default -> home
    assert api_server._context_for(None).is_home
    # default wins when no id
    state["deps"][0].is_default = True
    assert api_server._context_for(None).deployment_id == "d1"


def test_middleware_header_query_and_unknown(env, monkeypatch):
    from starlette.testclient import TestClient
    _, _, state = env
    monkeypatch.setattr(api_server, "_registry_snapshot", lambda force=False: state["deps"])
    seen = []

    @api_server.app.get("/api/__ctx_probe")
    def _probe():
        seen.append(_xc.current_output())
        return {"ok": True}
    # The app's SPA catch-all would shadow a route added late; put the probe first.
    routes = api_server.app.router.routes
    routes.insert(0, routes.pop())

    client = TestClient(api_server.app)
    assert client.get("/api/__ctx_probe", headers={"X-Dbxmetagen-Deployment": "d1"}).status_code == 200
    assert client.get("/api/__ctx_probe?deployment_id=d1").status_code == 200
    assert client.get("/api/__ctx_probe").status_code == 200
    r = client.get("/api/__ctx_probe", headers={"X-Dbxmetagen-Deployment": "x' OR 1=1 --"})
    assert r.status_code == 400
    assert seen == [("c", "comm_meta"), ("c", "comm_meta"), (api_server.CATALOG, api_server.SCHEMA)]


def test_tab_context_launch_targets_the_deployment(env, in_c):
    client, recorded, _ = env
    api_server.run_job(api_server.JobRunRequest(job_id=5, catalog_name="evil", schema_name="evil",
                                                table_names="c.sales.orders", ontology_bundle="healthcare",
                                                extra_params={"schema_name": "evil2"}))
    p = _params(client)
    assert (p["catalog_name"], p["schema_name"], p["ontology_bundle"]) == ("c", "comm_meta", "none")
    assert p["table_names"] == "c.sales.orders"    # free-form scope kept
    assert recorded == []                          # not a registry launch


def test_tab_context_refuses_lakebase_for_non_home(env, in_c):
    client, _, _ = env
    with pytest.raises(api_server.HTTPException) as e:
        api_server.run_job(api_server.JobRunRequest(job_name="_sync_graph_lakebase", job_id=7))
    assert e.value.status_code == 400
    client.jobs.run_now.assert_not_called()


def test_spawned_threads_see_the_request_context(in_c):
    import threading
    seen, done = [], threading.Event()
    api_server._spawn_with_obo(lambda: (seen.append(_xc.current_output()), done.set()))
    assert done.wait(5) and seen == [("c", "comm_meta")]


def test_agent_prompts_name_the_active_output(in_c):
    from agent import governance_agent, metric_view_agent, intent
    prompts = [governance_agent.GOVERNANCE_SYSTEM_PROMPT(), metric_view_agent._PLAN_PROMPT(),
               intent.KB_TABLE_CONTEXT()]
    try:  # metadata_agent needs a newer langgraph than some local envs have
        from agent import metadata_agent
        prompts.append(metadata_agent.PLOT_SYSTEM_PROMPT())
    except ImportError:
        pass
    for p in prompts:
        assert "c.comm_meta" in p


def test_lakebase_only_serves_home(in_c):
    assert api_server._lakebase_serves_current_output() is False


# ---- review fixes: registry resilience, guard by id, no create on read ---------------------

def test_registry_failure_keeps_last_snapshot(monkeypatch):
    good = [Deployment("d1", "C", ["c.s.*"], output_catalog="c", output_schema="out")]
    calls = {"n": 0}

    def load(active_only=True, create_if_missing=True):
        calls["n"] += 1
        if calls["n"] == 1:
            return good
        raise RuntimeError("warehouse timeout")

    monkeypatch.setattr(api_server, "_load_deployments", load)
    api_server._invalidate_registry_cache()
    assert api_server._registry_snapshot() == good
    assert api_server._registry_snapshot(force=True) == good      # failure -> last good, not []
    assert _xc.multi_output_active() is True


def test_registry_failure_without_snapshot_is_503(monkeypatch):
    from starlette.testclient import TestClient
    monkeypatch.setattr(api_server, "_load_deployments",
                        lambda active_only=True, create_if_missing=True: (_ for _ in ()).throw(RuntimeError("boom")))
    api_server._invalidate_registry_cache()
    r = TestClient(api_server.app).get("/api/config")
    assert r.status_code == 503


def test_missing_registry_table_means_no_deployments(monkeypatch):
    def load(active_only=True, create_if_missing=True):
        assert create_if_missing is False      # reads never CREATE on home
        raise RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] dbxmetagen_deployments")
    monkeypatch.setattr(api_server, "_load_deployments", load)
    api_server._invalidate_registry_cache()
    assert api_server._registry_snapshot() == []
    assert api_server.list_deployments() == []


def test_home_only_guard_resolves_launch_by_id(env, in_c, monkeypatch):
    client, _, _ = env
    monkeypatch.setattr(api_server, "_KNOWN_JOB_IDS", {"sync_graph_lakebase": 77})
    with pytest.raises(api_server.HTTPException) as e:
        api_server.run_job(api_server.JobRunRequest(job_id=77))
    assert e.value.status_code == 400
    client.jobs.run_now.assert_not_called()
    # unknown id: fall back to the job's own name
    from types import SimpleNamespace
    client.jobs.get.return_value = SimpleNamespace(settings=SimpleNamespace(name="[dev x] app_sync_graph_lakebase", parameters=[]))
    assert "sync_graph_lakebase" in api_server._job_label(client, 88, None)


def test_uploads_require_an_explicit_source_scope(monkeypatch):
    """A blank scope used to default to the app's own schema, which matches no source table."""
    monkeypatch.setattr(api_server, "_ensure_customer_acronyms_table", lambda: None)
    monkeypatch.setattr(api_server, "_ensure_customer_overrides_table", lambda: None)
    monkeypatch.setattr(api_server, "_resolve_ingest_source", lambda f, v: (b"a,b\n", "x.csv"))
    for scope in (None, "", "  "):
        with pytest.raises(api_server.HTTPException) as e:
            api_server.upload_customer_acronyms(file=None, scope=scope, scope_type="schema", volume_path="/v/x.csv")
        assert e.value.status_code == 400 and "scope is required" in e.value.detail
    for cat, sch in ((None, None), ("c", ""), ("", "s")):
        with pytest.raises(api_server.HTTPException) as e:
            api_server.upload_customer_overrides(file=None, catalog_name=cat, schema_name=sch,
                                                 table_name="", volume_path="/v/x.csv")
        assert e.value.status_code == 400 and "required" in e.value.detail

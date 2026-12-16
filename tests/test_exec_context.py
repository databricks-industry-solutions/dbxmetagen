"""Per-request output target (exec_context): strict fallback, routing, thread propagation."""

import os
import sys
import threading

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "apps", "dbxmetagen-app", "app"))
import exec_context as xc  # noqa: E402


@pytest.fixture(autouse=True)
def _reset():
    xc.set_multi_output(False)
    tok = xc.set_context(None)
    yield
    xc.reset_context(tok)
    xc.set_multi_output(False)


C = xc.ExecutionContext(catalog="cat_c", schema="sch_c", deployment_id="d-c", revision=2)


def test_context_wins():
    xc.set_context(C)
    assert xc.current_output() == ("cat_c", "sch_c")


def test_no_context_single_schema_falls_back_to_home():
    assert xc.current_output() == xc.home()


def test_no_context_with_other_output_schemas_raises():
    xc.set_multi_output(True)
    with pytest.raises(xc.MissingDeploymentContext):
        xc.current_output()


def test_home_tables_always_home():
    xc.set_context(C)
    for t in ("customer_context", "customer_acronyms", "customer_overrides",
              "dbxmetagen_deployments", "dbxmetagen_deployment_runs"):
        assert xc.fq_for(t).startswith(f"{xc.HOME_CATALOG}.{xc.HOME_SCHEMA}.")
    assert xc.fq_for("table_knowledge_base") == "cat_c.sch_c.table_knowledge_base"


def test_threads_do_not_inherit_but_bind_does():
    xc.set_context(C)
    seen = {}
    t = threading.Thread(target=lambda: seen.setdefault("raw", xc.current_context()))
    t.start(); t.join()
    t = threading.Thread(target=xc.bind(lambda: seen.setdefault("bound", xc.current_context())))
    t.start(); t.join()
    assert seen["raw"] is None and seen["bound"] == C


def test_bound_fn_can_run_concurrently():
    xc.set_context(C)
    seen, errs = [], []
    gate = threading.Barrier(4)

    def work():
        gate.wait(5)
        seen.append(xc.current_output())

    f = xc.bind(work)

    def safe():
        try:
            f()
        except Exception as e:  # pragma: no cover - would be the bug
            errs.append(e)

    ts = [threading.Thread(target=safe) for _ in range(4)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert not errs and seen == [("cat_c", "sch_c")] * 4


def test_context_pool_propagates_per_submission():
    with xc.ContextThreadPoolExecutor(max_workers=2) as pool:
        xc.set_context(C)
        a = pool.submit(xc.current_output)
        xc.set_context(xc.home_context())
        b = pool.submit(xc.current_output)
        assert a.result() == ("cat_c", "sch_c")
        assert b.result() == xc.home()


def test_run_with_restores_previous():
    xc.set_context(C)
    assert xc.run_with(xc.home_context(), xc.current_output) == xc.home()
    assert xc.current_output() == ("cat_c", "sch_c")


def test_cache_key_prefixed_with_output():
    xc.set_context(C)
    assert xc.cache_key("x", 1) == (("cat_c", "sch_c"), "x", 1)

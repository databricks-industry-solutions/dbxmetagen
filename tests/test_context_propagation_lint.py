"""Static guard: every thread / executor in the app carries the request context (OBO token and
active Deployment). Threads don't inherit ContextVars, so a bare Thread or pool silently runs
against home (or raises once several output schemas exist)."""

import ast
from pathlib import Path

APP = Path(__file__).resolve().parents[1] / "apps" / "dbxmetagen-app" / "app"
FILES = [APP / "api_server.py", APP / "pages_routes.py"] + sorted((APP / "agent").glob("*.py"))
BIND_NAMES = {"bind", "_bind_ctx"}


def _is_bound(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and (
        (isinstance(node.func, ast.Name) and node.func.id in BIND_NAMES)
        or (isinstance(node.func, ast.Attribute) and node.func.attr in BIND_NAMES)
    )


def _pool_names(tree: ast.Module) -> set:
    """Names that refer to the context-carrying pool in this module."""
    names = {"ContextThreadPoolExecutor"}
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom) and n.module == "exec_context":
            for a in n.names:
                if a.name == "ContextThreadPoolExecutor":
                    names.add(a.asname or a.name)
    return names


def _violations():
    out = []
    for f in FILES:
        tree = ast.parse(f.read_text())
        pools = _pool_names(tree)
        for n in ast.walk(tree):
            if not isinstance(n, ast.Call):
                continue
            fn = n.func
            name = fn.attr if isinstance(fn, ast.Attribute) else getattr(fn, "id", "")
            if name == "Thread":
                target = next((k.value for k in n.keywords if k.arg == "target"), None)
                if target is not None and not _is_bound(target):
                    out.append(f"{f.name}:{n.lineno} threading.Thread target not wrapped in bind()")
            elif name == "ThreadPoolExecutor":
                if isinstance(fn, ast.Attribute) or fn.id not in pools:
                    out.append(f"{f.name}:{n.lineno} plain ThreadPoolExecutor (use exec_context.ContextThreadPoolExecutor)")
    return out


def test_threads_and_pools_carry_context():
    assert _violations() == []


def test_no_module_level_cached_fq_functions():
    """@lru_cache/@cache on functions that build output FQNs would pin one schema forever."""
    bad = []
    for f in FILES:
        tree = ast.parse(f.read_text())
        for n in tree.body:
            if isinstance(n, ast.FunctionDef):
                decos = {getattr(d, "attr", getattr(d, "id", "")) for d in n.decorator_list}
                if decos & {"lru_cache", "cache"}:
                    body = ast.unparse(n)
                    if "fq(" in body or "current_output(" in body or "out_catalog(" in body:
                        bad.append(f"{f.name}:{n.name}")
    assert bad == []


def test_no_direct_env_reads_of_the_output_schema():
    """Output data must go through exec_context; reading CATALOG_NAME/SCHEMA_NAME at call time
    pins home. Module-level home constants (back-compat) are the only allowed reads."""
    bad = []
    for f in [APP / "api_server.py", APP / "pages_routes.py"] + sorted((APP / "agent").glob("*.py")):
        tree = ast.parse(f.read_text())
        for n in ast.walk(tree):
            if isinstance(n, ast.Call) and getattr(n.func, "attr", "") == "get" and n.args and \
                    isinstance(n.args[0], ast.Constant) and n.args[0].value in ("CATALOG_NAME", "SCHEMA_NAME"):
                bad.append((f.name, n.lineno))
        # allow module-level "CATALOG = os.environ.get(...)" definitions
        allowed = {(f.name, n.lineno) for n in tree.body if isinstance(n, ast.Assign)
                   and isinstance(n.value, ast.Call) and getattr(n.value.func, "attr", "") == "get"}
        bad = [b for b in bad if b not in allowed]
    bad = [b for b in bad if b[0] != "tracing.py"]
    assert bad == []

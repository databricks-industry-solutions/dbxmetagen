"""snap_exact: whether an AI entity label matched an allowed type exactly or had to be
snapped. Persisted on entity attributes and on ontology_column_properties."""

import inspect
from types import SimpleNamespace

from dbxmetagen.ontology import EntityDiscoverer, OntologyBuilder


def _disc():
    d = EntityDiscoverer.__new__(EntityDiscoverer)
    d._inexact_col_snaps = set()
    return d


def test_record_col_snap_tracks_only_inexact_columns():
    d = _disc()
    rows = [SimpleNamespace(column_name="cust", table_name="c.s.orders"),
            {"column_name": "prod", "table_name": "c.s.orders"}]
    d._record_col_snap(rows, "cust", exact=True)
    assert d._inexact_col_snaps == set()
    d._record_col_snap(rows, "cust", exact=False)
    d._record_col_snap(rows, "prod", exact=False)
    d._record_col_snap(rows, "missing", exact=False)
    assert d._inexact_col_snaps == {("c.s.orders", "cust"), ("c.s.orders", "prod")}


def test_every_entity_snap_site_writes_snap_exact():
    table_sites = [
        EntityDiscoverer._batch_ai_classify_tables if hasattr(EntityDiscoverer, "_batch_ai_classify_tables") else None,
        EntityDiscoverer._three_pass_classify_table,
        EntityDiscoverer._ai_classify_table,
    ]
    for fn in [f for f in table_sites if f is not None]:
        assert '"snap_exact"' in inspect.getsource(fn), fn.__name__
    for fn in (EntityDiscoverer._classify_column_chunk, EntityDiscoverer._ai_query_classify_columns,
               EntityDiscoverer._ai_classify_column):
        assert "_record_col_snap(" in inspect.getsource(fn), fn.__name__


def test_all_enforce_call_sites_are_covered():
    """Every _enforce_entity_value call lives in a function that records snap_exact."""
    import dbxmetagen.ontology as mod
    src = inspect.getsource(mod)
    funcs = [m for m in dir(EntityDiscoverer) if callable(getattr(EntityDiscoverer, m, None))]
    for name in funcs:
        fsrc = inspect.getsource(getattr(EntityDiscoverer, name)) if hasattr(getattr(EntityDiscoverer, name), "__code__") else ""
        if "_enforce_entity_value(" in fsrc:
            assert '"snap_exact"' in fsrc or "_record_col_snap(" in fsrc, name
    assert src.count("_enforce_entity_value(") >= 8


def test_column_properties_carry_snap_exact():
    src = inspect.getsource(OntologyBuilder.classify_column_properties)
    assert "attributes['snap_exact'] AS snap_exact" in src
    assert '"snap_exact": snap_exact' in src
    assert 'StructField("snap_exact", BooleanType(), nullable=True)' in src
    assert "target.snap_exact = source.snap_exact" in src
    assert '("snap_exact", "BOOLEAN")' in inspect.getsource(OntologyBuilder.create_column_properties_table)

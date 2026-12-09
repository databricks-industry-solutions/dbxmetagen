"""Deployment registry rules (pure)."""

import pytest

from dbxmetagen.deployments import (
    Deployment,
    build_snapshot,
    effective_bundle_key,
    patterns_overlap,
    resolve_tables_sql,
    validate_deployment,
)

HOME = ("main", "metadata")


def _d(did, name, patterns, bundle="general", out="main.metadata", default=False):
    cat, sch = (out.split(".") if out else (None, None))
    return Deployment(deployment_id=did, name=name, table_patterns=patterns, ontology_bundle=bundle,
                      output_catalog=cat, output_schema=sch, is_default=default)


@pytest.mark.parametrize("a,b,expected", [
    ("c.s.t", "c.s.t", True),
    ("C.S.T", "c.s.t", True),
    ("c.s.*", "c.s.t", True),
    ("c.s.t", "c.s.*", True),
    ("c.s.*", "c.s.*", True),
    ("c.s.*", "c.s2.*", False),
    ("c.s.t", "c.s.u", False),
    ("c.s.t", "c2.s.t", False),
])
def test_patterns_overlap(a, b, expected):
    assert patterns_overlap(a, b) is expected


@pytest.mark.parametrize("bundle,key", [("none", "none"), ("OFF", "none"), ("", "general"),
                                        (None, "general"), ("Healthcare", "healthcare")])
def test_effective_bundle_key(bundle, key):
    assert effective_bundle_key(bundle) == key


def test_valid_deployment():
    c = _d("2", "Commercial", ["c.sales.*"], out="c.comm_meta")
    assert validate_deployment(c, [_d("1", "Clinical", ["c.clin.*"])], *HOME, schema_bundles=set()) == []


def test_bad_patterns_and_half_output():
    c = Deployment("x", "X", ["c.s", "c.*.*", "c.s.t;drop"], output_catalog="c")
    errs = validate_deployment(c, [], *HOME)
    assert sum("not a valid table pattern" in e for e in errs) == 3
    assert any("Set the output catalog and output schema" in e for e in errs)


def test_overlap_rejected_across_output_schemas():
    errs = validate_deployment(_d("2", "B", ["c.clin.visits"], out="c.b_meta"),
                               [_d("1", "A", ["c.clin.*"], out="c.a_meta")], *HOME)
    assert any("overlap" in e for e in errs)


def test_one_deployment_per_output_schema():
    errs = validate_deployment(_d("2", "B", ["c.two.*"]), [_d("1", "A", ["c.one.*"])], *HOME)
    assert any("already belongs to Deployment 'A'" in e for e in errs)
    # naming home explicitly is the same schema
    errs = validate_deployment(_d("2", "B", ["c.two.*"], out="main.metadata"), [_d("1", "A", ["c.one.*"])], *HOME)
    assert any("already belongs" in e for e in errs)


def test_bundle_change_on_populated_schema_rejected_including_none():
    prev = _d("1", "A", ["c.one.*"], bundle="healthcare", out="c.a")
    for new_bundle in ("general", "none"):
        cand = _d("1", "A", ["c.one.*"], bundle=new_bundle, out="c.a")
        errs = validate_deployment(cand, [prev], *HOME, schema_bundles={"healthcare"}, previous=prev)
        assert any("can't change" in e for e in errs), new_bundle


def test_bundle_change_allowed_on_empty_schema():
    prev = _d("1", "A", ["c.one.*"], bundle="healthcare", out="c.a")
    cand = _d("1", "A", ["c.one.*"], bundle="none", out="c.a")
    assert validate_deployment(cand, [prev], *HOME, schema_bundles=set(), previous=prev) == []


def test_new_deployment_on_foreign_bundle_schema_rejected():
    cand = _d("2", "B", ["c.two.*"], bundle="general", out="c.legacy")
    errs = validate_deployment(cand, [], *HOME, schema_bundles={"healthcare", "general"})
    assert any("already holds ontology output from healthcare" in e for e in errs)
    # same effective bundle ('' == general) is fine
    cand = _d("2", "B", ["c.two.*"], bundle="", out="c.legacy")
    assert validate_deployment(cand, [], *HOME, schema_bundles={"general"}) == []


def test_unknown_bundle_and_single_default():
    errs = validate_deployment(_d("2", "B", ["c.two.*"], bundle="nope", out="c.b", default=True),
                               [_d("1", "A", ["c.one.*"], default=True)], *HOME, known_bundles={"general"})
    assert any("not found" in e for e in errs)
    assert any("Only one Deployment can be the default" in e for e in errs)
    assert validate_deployment(_d("2", "B", ["c.two.*"], bundle="none", out="c.b"), [], *HOME,
                               known_bundles={"general"}) == []


def test_resolve_tables_sql_groups_by_catalog():
    sql = resolve_tables_sql(["c1.s.*", "c1.s2.t", "c2.x.*"])
    assert set(sql) == {"c1", "c2"}
    assert "`c1`.information_schema.tables" in sql["c1"]
    assert "lower(table_schema) = 's'" in sql["c1"] and "lower(table_name) = 't'" in sql["c1"]


def test_snapshot_refuses_empty_scope_and_flags_home():
    d = _d("1", "A", ["c.one.*"])
    with pytest.raises(ValueError):
        build_snapshot(d, [], *HOME)
    s = build_snapshot(d, ["c.one.b", "c.one.a", "c.one.a"], *HOME)
    assert s.table_names == ["c.one.a", "c.one.b"] and s.is_home
    s = build_snapshot(_d("2", "B", ["c.two.*"], out="c.b_meta"), ["c.two.x"], *HOME)
    assert (s.output_catalog, s.output_schema, s.is_home) == ("c", "b_meta", False)


def test_output_schema_is_required():
    for out in ((None, None), ("c", None), (None, "s")):
        d = Deployment("x", "X", ["c.s.*"], output_catalog=out[0], output_schema=out[1])
        assert any("Set the output catalog and output schema" in e for e in validate_deployment(d, [], *HOME))

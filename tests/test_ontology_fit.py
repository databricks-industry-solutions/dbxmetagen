"""Ontology fit diagnostic: warn-only, thresholds, and SQL shape."""

from dbxmetagen.ontology_fit import fit_summary_sql, fit_warning


def test_warns_on_low_exact_share():
    w = fit_warning({"bundle": "fhir_r4", "pct_exact": "0.32", "pct_generic": "0.05"})
    assert w and "32%" in w and "none" in w


def test_warns_on_many_generic_types():
    w = fit_warning({"bundle": "x", "pct_exact": 0.9, "pct_generic": 0.45})
    assert w and "45%" in w


def test_warns_on_low_mean_confidence_even_with_exact_labels():
    # Measured: fhir_r4 on a commercial star schema -> 100% exact labels, mean confidence 0.18.
    w = fit_warning({"bundle": "fhir_r4", "pct_exact": "1.000", "pct_generic": "0.000",
                     "mean_confidence": "0.181"})
    assert w and "0.18" in w
    # general on the same schema: 0.95 -> no warning.
    assert fit_warning({"pct_exact": "1.000", "pct_generic": "0.000", "mean_confidence": "0.953"}) is None


def test_never_returns_a_positive_verdict():
    assert fit_warning({"pct_exact": 0.99, "pct_generic": 0.0, "mean_confidence": 0.9}) is None
    assert fit_warning({"pct_exact": 0.5, "pct_generic": 0.3, "mean_confidence": 0.5}) is None   # cutoffs are strict


def test_unknown_values_do_not_warn():
    assert fit_warning({"pct_exact": None, "pct_generic": ""}) is None
    assert fit_warning({}) is None


def test_sql_shape():
    sql = fit_summary_sql("c", "s")
    for t in ("c.s.ontology_entities", "c.s.ontology_column_properties", "c.s.column_knowledge_base"):
        assert t in sql
    assert "attributes['snap_exact']" in sql
    assert "COALESCE(auto_discovered, TRUE) = TRUE" in sql
    assert "GROUP BY bundle" in sql

"""Shared app-managed inputs are read from the context schema (default: the output schema)."""

import inspect

from dbxmetagen.config import MetadataConfig


def _cfg(**kw):
    base = dict(skip_yaml_loading=True, catalog_name="out_cat", schema_name="out_sch", mode="comment")
    base.update(kw)
    return MetadataConfig(**base)


def test_context_defaults_to_output_schema():
    c = _cfg()
    assert (c.context_catalog_name, c.context_schema_name) == ("out_cat", "out_sch")
    c = _cfg(context_catalog_name="", context_schema_name="  ")
    assert (c.context_catalog_name, c.context_schema_name) == ("out_cat", "out_sch")


def test_explicit_context_wins():
    c = _cfg(context_catalog_name="home_cat", context_schema_name="home_sch")
    assert (c.context_catalog_name, c.context_schema_name) == ("home_cat", "home_sch")


def test_generation_reads_shared_inputs_from_context_schema():
    import dbxmetagen.processing as p
    src = inspect.getsource(p.generate_and_persist_metadata)
    assert "prefetch_customer_context(\n                spark, _ctx_cat, _ctx_sch" in src
    assert "prefetch_acronyms(spark, _ctx_cat, _ctx_sch)" in src
    assert "prefetch_customer_overrides(spark, _ctx_cat, _ctx_sch)" in src


def test_ontology_bundle_lookup_uses_context_schema():
    from dbxmetagen.ontology import OntologyConfig
    c = OntologyConfig(catalog_name="out_cat", schema_name="out_sch")
    assert (c.bundle_catalog, c.bundle_schema) == ("out_cat", "out_sch")
    c = OntologyConfig(catalog_name="out_cat", schema_name="out_sch",
                       context_catalog_name="home_cat", context_schema_name="home_sch")
    assert (c.bundle_catalog, c.bundle_schema) == ("home_cat", "home_sch")


def test_customer_context_prereq_checked_in_context_schema():
    """validate_optional_tables must look for customer_context where it is read (the context
    schema), or a run into another output schema silently turns customer context off."""
    from types import SimpleNamespace
    from unittest.mock import patch
    import dbxmetagen.processing as p
    cfg = SimpleNamespace(catalog_name="out_cat", schema_name="out_sch",
                          context_catalog_name="home_cat", context_schema_name="home_sch",
                          use_customer_context=True)
    checked = []
    with patch.object(p, "table_exists_uc", side_effect=lambda s, fq: checked.append(fq) or fq.startswith("home_cat.")):
        p.validate_optional_tables(object(), cfg)
    assert "home_cat.home_sch.customer_context" in checked
    assert cfg.use_customer_context is True

"""Bundle-version staleness uses equality (MAX on strings ranks '1.10' below '1.9'), and the
entity MERGE keeps ontology_bundle in sync on update."""

import inspect

from dbxmetagen.ontology import EntityDiscoverer, OntologyBuilder


def test_incremental_checks_use_equality_not_max():
    src = inspect.getsource(EntityDiscoverer)
    assert "MAX(bundle_version) AS last_bundle_version" not in src
    assert src.count("AS stale_bundle_version") == 2
    assert src.count("oe.stale_bundle_version = 1") == 2


def test_previous_version_is_most_recent_not_max():
    src = inspect.getsource(OntologyBuilder.run)
    assert "SELECT MAX(bundle_version)" not in src
    assert "ORDER BY updated_at DESC NULLS LAST LIMIT 1" in src


def test_entity_merge_updates_ontology_bundle():
    src = inspect.getsource(OntologyBuilder._store_entities)
    assert "target.ontology_bundle = source.ontology_bundle" in src
    assert "COALESCE(target.ontology_bundle, '') != COALESCE(source.ontology_bundle, '')" in src

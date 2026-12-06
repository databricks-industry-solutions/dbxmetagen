"""ontology_bundle interpretation: 'none'/'off' disable, '' = default generic, else the name."""

import pytest

from dbxmetagen.ontology_resolve import (
    DEFAULT_BUNDLE,
    GENERAL_DOMAIN_CONFIG,
    effective_bundle,
    effective_domain_config,
    is_ontology_disabled,
    is_reserved_bundle_name,
)


@pytest.mark.parametrize("value,expected", [
    ("none", True), ("NONE", True), (" None ", True), ("off", True), ("OFF", True),
    ("none.yaml", True), ("", False), (None, False), ("general", False),
    ("healthcare", False), ("nonexistent", False), ("offset", False),
])
def test_is_ontology_disabled(value, expected):
    assert is_ontology_disabled(value) is expected
    assert is_reserved_bundle_name(value) is expected


def test_is_ontology_disabled_ignores_non_strings():
    from unittest.mock import MagicMock
    assert is_ontology_disabled(MagicMock()) is False


@pytest.mark.parametrize("bundle,loaded_from,expected", [
    ("none", None, None),
    ("off", "configurations/ontology_bundles/healthcare.yaml", None),
    ("", None, DEFAULT_BUNDLE),
    (None, None, DEFAULT_BUNDLE),
    ("", "configurations/ontology_config.yaml", DEFAULT_BUNDLE),
    ("", "configurations/ontology_bundles/healthcare.yaml", "healthcare"),
    ("", "/Volumes/c/s/v/ontology_bundles/my_onto.yaml", "my_onto"),
    ("", "configurations/ontology_bundles/none.yaml", DEFAULT_BUNDLE),
    ("fhir_r4", "configurations/ontology_bundles/healthcare.yaml", "fhir_r4"),
    (" retail_cpg ", None, "retail_cpg"),
])
def test_effective_bundle(bundle, loaded_from, expected):
    assert effective_bundle(bundle, loaded_from) == expected


@pytest.mark.parametrize("bundle,path,expected", [
    ("none", None, GENERAL_DOMAIN_CONFIG),
    ("off", "", GENERAL_DOMAIN_CONFIG),
    ("", None, GENERAL_DOMAIN_CONFIG),
    (None, None, GENERAL_DOMAIN_CONFIG),
    ("healthcare", None, None),
    ("none", "configurations/domain_config_retail_cpg.yaml", "configurations/domain_config_retail_cpg.yaml"),
    ("healthcare", " custom.yaml ", "custom.yaml"),
])
def test_effective_domain_config(bundle, path, expected):
    assert effective_domain_config(bundle, path) == expected

"""Tests for main-pipeline performance changes (comment / PI / domain modes).

Each class covers one change and asserts the cost property it targets (how many
engine builds, client constructions, SQL round trips, uploads) as well as the
behaviour it must preserve.
"""

import sys
import types
from unittest.mock import MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Presidio / spaCy engine is built once per process, not once per chunk
# ---------------------------------------------------------------------------


class TestCachedAnalyzerEngine:
    def setup_method(self):
        from dbxmetagen import deterministic_pi

        deterministic_pi.get_cached_analyzer_engine.cache_clear()

    teardown_method = setup_method

    def test_engine_built_once_for_repeated_calls(self):
        from dbxmetagen import deterministic_pi

        with patch.object(deterministic_pi, "get_analyzer_engine") as build:
            build.return_value = object()
            a = deterministic_pi.get_cached_analyzer_engine("en_core_web_md")
            b = deterministic_pi.get_cached_analyzer_engine("en_core_web_md")
        assert a is b
        assert build.call_count == 1

    def test_different_model_builds_separately(self):
        from dbxmetagen import deterministic_pi

        with patch.object(deterministic_pi, "get_analyzer_engine") as build:
            build.side_effect = lambda **kw: object()
            deterministic_pi.get_cached_analyzer_engine("en_core_web_md")
            deterministic_pi.get_cached_analyzer_engine("en_core_web_lg")
        assert build.call_count == 2

    def test_failed_build_is_not_cached(self):
        from dbxmetagen import deterministic_pi

        with patch.object(deterministic_pi, "get_analyzer_engine") as build:
            build.side_effect = [ImportError("presidio_analyzer missing"), object()]
            with pytest.raises(ImportError):
                deterministic_pi.get_cached_analyzer_engine("en_core_web_md")
            deterministic_pi.get_cached_analyzer_engine("en_core_web_md")
        assert build.call_count == 2

    def test_process_table_reuses_engine_across_calls(self, tmp_path):
        from dbxmetagen import deterministic_pi

        cfg = types.SimpleNamespace(
            catalog_name="c", schema_name="s", volume_name="v",
            current_user="u@example.com", spacy_model_names="en_core_web_md",
        )
        data = {"column_contents": {"columns": ["a"], "data": [["x"], ["y"]]}}
        with patch.object(deterministic_pi, "get_analyzer_engine") as build, \
             patch.object(deterministic_pi, "classify_column", return_value=("None", [])), \
             patch.object(deterministic_pi.os, "makedirs"), \
             patch("builtins.open", MagicMock()):
            build.return_value = object()
            deterministic_pi.process_table(cfg, data)
            deterministic_pi.process_table(cfg, data)
        assert build.call_count == 1

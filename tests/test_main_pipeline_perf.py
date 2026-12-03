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


# ---------------------------------------------------------------------------
# Retry classification
# ---------------------------------------------------------------------------


class _HTTPError(Exception):
    def __init__(self, msg, status_code=None, headers=None):
        super().__init__(msg)
        self.status_code = status_code
        self.response = types.SimpleNamespace(
            status_code=status_code, headers=headers or {}
        )


class TestRetryClassification:
    def test_auth_and_bad_request_not_retryable(self):
        from dbxmetagen.error_handling import is_retryable

        for code in (400, 401, 403, 404):
            assert not is_retryable(_HTTPError("boom", status_code=code))

    def test_rate_limit_and_server_errors_retryable(self):
        from dbxmetagen.error_handling import is_retryable

        assert is_retryable(_HTTPError("slow down", status_code=429))
        assert is_retryable(_HTTPError("oops", status_code=503))
        assert is_retryable(TimeoutError("read timed out"))
        assert is_retryable(Exception("REQUEST_LIMIT_EXCEEDED: try later"))

    def test_message_markers_not_retryable(self):
        from dbxmetagen.error_handling import is_retryable

        assert not is_retryable(Exception("This model's maximum context length is 200000"))
        assert not is_retryable(Exception("PERMISSION_DENIED: no access to endpoint"))

    def test_unknown_errors_stay_retryable(self):
        from dbxmetagen.error_handling import is_retryable

        assert is_retryable(ValueError("could not parse"))

    def test_truncation_not_retryable_but_empty_is(self):
        from dbxmetagen.chat_client import (
            StructuredEmptyResponseError, StructuredTruncationError,
        )
        from dbxmetagen.error_handling import is_retryable

        assert not is_retryable(StructuredTruncationError("cut off"))
        assert is_retryable(StructuredEmptyResponseError("empty"))

    def test_retry_after_header_is_honoured(self):
        from dbxmetagen import error_handling

        exc = _HTTPError("429", status_code=429, headers={"retry-after": "7"})
        assert error_handling.retry_after_seconds(exc) == 7.0
        with patch.object(error_handling.time, "sleep") as sleep:
            error_handling.backoff_for(exc, 0)
        assert sleep.call_args[0][0] >= 7.0

    def test_retry_after_capped(self):
        from dbxmetagen.error_handling import retry_after_seconds

        exc = _HTTPError("429", status_code=429, headers={"Retry-After": "9999"})
        assert retry_after_seconds(exc) == 60.0


class TestGeneratorRetryPolicy:
    def _generator(self, side_effect):
        from dbxmetagen.metadata_generator import CommentGenerator, PIIdentifier

        gens = []
        for cls in (CommentGenerator, PIIdentifier):
            g = cls()
            g.config = MagicMock()
            g.chat_client = MagicMock()
            g.chat_client.create_structured_completion.side_effect = side_effect
            gens.append(g)
        return gens

    def test_non_retryable_error_raises_after_one_attempt(self):
        for g in self._generator(_HTTPError("denied", status_code=403)):
            with patch("dbxmetagen.error_handling.time.sleep") as sleep:
                with pytest.raises(_HTTPError):
                    g._get_chat_completion(g.config, "p", "m", 10, 0.0)
            assert g.chat_client.create_structured_completion.call_count == 1
            sleep.assert_not_called()

    def test_retryable_error_retried(self):
        for g in self._generator([_HTTPError("busy", status_code=503), "ok"]):
            with patch("dbxmetagen.error_handling.time.sleep"):
                assert g._get_chat_completion(g.config, "p", "m", 10, 0.0) == "ok"
            assert g.chat_client.create_structured_completion.call_count == 2

    def test_truncation_not_retried(self):
        from dbxmetagen.chat_client import StructuredTruncationError

        for g in self._generator(StructuredTruncationError("cut")):
            with patch("dbxmetagen.error_handling.time.sleep"):
                with pytest.raises(StructuredTruncationError):
                    g._get_chat_completion(g.config, "p", "m", 10, 0.0)
            assert g.chat_client.create_structured_completion.call_count == 1


# ---------------------------------------------------------------------------
# invoke_structured: client reuse + tool-calling capability memo
# ---------------------------------------------------------------------------


class TestInvokeStructuredReuse:
    def setup_method(self):
        from dbxmetagen import chat_client

        chat_client._LLM_CACHE.clear()

    teardown_method = setup_method

    def _model(self):
        from pydantic import BaseModel

        class M(BaseModel):
            name: str

        return M

    def test_client_built_once_across_calls(self):
        from dbxmetagen import chat_client

        M = self._model()
        with patch.object(chat_client, "ChatDatabricks") as Chat:
            Chat.return_value.with_structured_output.return_value.invoke.return_value = M(name="a")
            chat_client.invoke_structured("ep", [{"role": "user", "content": "x"}], M)
            chat_client.invoke_structured("ep", [{"role": "user", "content": "y"}], M)
        assert Chat.call_count == 1

    def test_client_rebuilt_after_ttl(self):
        from dbxmetagen import chat_client

        M = self._model()
        with patch.object(chat_client, "ChatDatabricks") as Chat, \
             patch.object(chat_client.time, "monotonic", side_effect=[0.0, 10_000.0]):
            Chat.return_value.with_structured_output.return_value.invoke.return_value = M(name="a")
            chat_client.invoke_structured("ep", [], M)
            chat_client.invoke_structured("ep", [], M)
        assert Chat.call_count == 2

    def test_capability_error_switches_endpoint_to_json_mode(self):
        from dbxmetagen import chat_client

        M = self._model()
        with patch.object(chat_client, "ChatDatabricks") as Chat:
            llm = Chat.return_value
            llm.with_structured_output.return_value.invoke.side_effect = Exception(
                "BAD_REQUEST: tool calling is not supported for this endpoint"
            )
            llm.invoke.return_value = types.SimpleNamespace(
                content='{"name": "j"}', response_metadata={"finish_reason": "stop"}
            )
            assert chat_client.invoke_structured("ep", [], M).name == "j"
            assert chat_client.invoke_structured("ep", [], M).name == "j"
        # Tool path attempted only on the first call.
        assert llm.with_structured_output.return_value.invoke.call_count == 1
        assert llm.invoke.call_count == 2

    @pytest.mark.parametrize("err", [
        Exception("429 Too Many Requests: rate limit on tool calls"),
        TimeoutError("tool call timed out"),
        Exception("1 validation error for M: name field required"),
        Exception("connection reset"),
    ])
    def test_transient_or_validation_errors_do_not_pin_json_mode(self, err):
        from dbxmetagen import chat_client

        M = self._model()
        with patch.object(chat_client, "ChatDatabricks") as Chat:
            llm = Chat.return_value
            llm.with_structured_output.return_value.invoke.side_effect = [err, M(name="t")]
            llm.invoke.return_value = types.SimpleNamespace(
                content='{"name": "j"}', response_metadata={"finish_reason": "stop"}
            )
            assert chat_client.invoke_structured("ep", [], M).name == "j"
            assert chat_client.invoke_structured("ep", [], M).name == "t"
        assert llm.with_structured_output.return_value.invoke.call_count == 2


# ---------------------------------------------------------------------------
# Chunk loop in processing.get_generated_metadata_data_aware
# ---------------------------------------------------------------------------


def _cfg(**overrides):
    from dbxmetagen.config import MetadataConfig

    kw = dict(
        skip_yaml_loading=True, catalog_name="cat", schema_name="sch",
        mode="comment", allow_manual_override=False, columns_per_call=2,
        sample_size=5, registered_model_name="default",
    )
    kw.update(overrides)
    return MetadataConfig(**kw)


class _ProcessingStubs:
    @classmethod
    def setup_class(cls):
        from conftest import install_processing_stubs

        cls._saved = install_processing_stubs()
        import dbxmetagen.processing as pm

        cls.pm = pm

    @classmethod
    def teardown_class(cls):
        from conftest import uninstall_processing_stubs

        uninstall_processing_stubs(cls._saved)


class TestGeneratorReusedAcrossChunks(_ProcessingStubs):
    def test_generator_created_once_per_table(self):
        pm = self.pm
        df = MagicMock()
        df.columns = ["a", "b", "c", "d", "e", "f"]
        df.count.return_value = 100
        chunks = [MagicMock(columns=["a", "b"]), MagicMock(columns=["c", "d"]),
                  MagicMock(columns=["e", "f"])]
        generator = MagicMock()
        generator.get_responses.return_value = (MagicMock(), None)
        with patch.object(pm, "_is_metric_view", return_value=False), \
             patch.object(pm, "read_table_with_type_conversion", return_value=df), \
             patch.object(pm, "chunk_df", return_value=chunks), \
             patch.object(pm, "sample_df", side_effect=lambda c, *a, **k: c), \
             patch.object(pm, "PromptFactory") as PF, \
             patch.object(pm, "check_token_length_against_num_words"), \
             patch.object(pm, "MetadataGeneratorFactory") as MGF:
            PF.create_prompt.return_value = MagicMock(spec=["create_prompt_template", "prompt_content"])
            MGF.create_generator.return_value = generator
            out = pm.get_generated_metadata_data_aware(MagicMock(), _cfg(), "cat.sch.t")
        assert len(out) == 3
        assert MGF.create_generator.call_count == 1
        assert generator.get_responses.call_count == 3


# ---------------------------------------------------------------------------
# Table-level metadata fetched once per table (TableContext)
# ---------------------------------------------------------------------------


class _FakeDF:
    """Chainable stand-in for a Spark DataFrame returned by spark.sql()."""

    def __init__(self, rows=None):
        self._rows = rows or []

    def collect(self):
        return list(self._rows)

    def toPandas(self):
        import pandas as pd

        return pd.DataFrame(columns=["info_name", "info_value"])

    def __getattr__(self, name):  # filter/select/groupBy/agg/... return self
        return lambda *a, **k: self

    def __getitem__(self, key):
        return MagicMock()


class TestTableContextMemo:
    def _prompt_cls(self):
        from dbxmetagen.prompts import Prompt

        class _P(Prompt):
            def convert_to_comment_input(self):
                return {"table_name": self.full_table_name,
                        "column_contents": {"columns": list(self.df.columns)}}

            def create_prompt_template(self):
                return {}

        return _P

    def _config(self):
        return types.SimpleNamespace(
            mode="comment", add_metadata=True, include_lineage=False,
            include_profiling_context=True, include_constraint_context=True,
            include_datatype_from_metadata=True,
            include_possible_data_fields_in_metadata=True,
            include_existing_table_comment=True, catalog_name="out",
            schema_name="res", pi_classification_tag_name="data_classification",
            pi_subclassification_tag_name="data_subclassification",
            use_kb_comments=True,
        )

    def _run(self, share_context):
        from dbxmetagen import prompts

        spark = MagicMock()
        spark.sql.side_effect = lambda q: _FakeDF()
        P = self._prompt_cls()
        cfg = self._config()
        ctx = prompts.TableContext() if share_context else None
        with patch.object(prompts, "SparkSession") as SS:
            SS.builder.getOrCreate.return_value = spark
            for cols in (["a", "b"], ["c", "d"], ["e", "f"]):
                p = P(cfg, types.SimpleNamespace(columns=cols), "cat.sch.t",
                      table_context=ctx)
                p.enrich_from_knowledge_base()
                p.enrich_from_ontology()
        return [c.args[0] for c in spark.sql.call_args_list]

    @staticmethod
    def _count(queries, needle):
        return sum(needle in q for q in queries)

    @pytest.mark.parametrize("needle", [
        "information_schema.column_tags",
        "information_schema.table_tags",
        "information_schema.table_constraints",
        "information_schema.tables",
        "information_schema.columns",
        "table_knowledge_base",
        "column_knowledge_base",
        "ontology_entities",
        "column_profiling_stats",
        "extended_table_metadata",
    ])
    def test_table_level_queries_run_once_for_three_chunks(self, needle):
        queries = self._run(share_context=True)
        assert self._count(queries, needle) == 1, needle

    def test_without_shared_context_behaviour_matches_old_per_chunk(self):
        queries = self._run(share_context=False)
        assert self._count(queries, "information_schema.table_tags") == 3

    def test_describe_extended_still_per_column(self):
        queries = self._run(share_context=True)
        assert self._count(queries, "DESCRIBE EXTENDED") == 6

    def test_info_schema_columns_sliced_per_chunk(self):
        from dbxmetagen import prompts

        rows = [{"column_name": c, "data_type": "string", "comment": None}
                for c in ("a", "b", "c")]
        spark = MagicMock()
        spark.sql.side_effect = lambda q: _FakeDF(rows if "information_schema.columns" in q else [])
        P = self._prompt_cls()
        cfg = self._config()
        ctx = prompts.TableContext()
        with patch.object(prompts, "SparkSession") as SS:
            SS.builder.getOrCreate.return_value = spark
            p1 = P(cfg, types.SimpleNamespace(columns=["a", "b"]), "cat.sch.t", table_context=ctx)
            p2 = P(cfg, types.SimpleNamespace(columns=["c"]), "cat.sch.t", table_context=ctx)
        assert set(p1.prompt_content["column_contents"]["column_metadata"]) == {"a", "b"}
        assert set(p2.prompt_content["column_contents"]["column_metadata"]) == {"c"}


class TestDfToJson:
    def test_empty_returns_legacy_empty_value_without_isempty(self):
        from dbxmetagen.prompts import Prompt

        df = MagicMock()
        df.select.return_value.collect.return_value = []
        assert Prompt.df_to_json(df) == {}
        df.isEmpty.assert_not_called()

    def test_rows_joined_as_json_array(self):
        from dbxmetagen.prompts import Prompt

        df = MagicMock()
        df.select.return_value.collect.return_value = [
            types.SimpleNamespace(json_data='{"a":1}'),
            types.SimpleNamespace(json_data='{"a":2}'),
        ]
        assert Prompt.df_to_json(df) == '[{"a":1},{"a":2}]'

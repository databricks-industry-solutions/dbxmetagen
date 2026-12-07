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
        sample_size=5,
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
        generator = MagicMock()
        generator.get_responses.side_effect = lambda *a, **k: (MagicMock(), None)
        with patch.object(pm, "_is_metric_view", return_value=False), \
             patch.object(pm, "read_table_with_type_conversion", return_value=df), \
             patch.object(pm, "sample_table_pdf", return_value=MagicMock()) as pool, \
             patch.object(pm, "select_chunk_rows", return_value=MagicMock()), \
             patch.object(pm, "PromptFactory") as PF, \
             patch.object(pm, "check_token_length_against_num_words"), \
             patch.object(pm, "MetadataGeneratorFactory") as MGF:
            PF.create_prompt.return_value = MagicMock(spec=["create_prompt_template", "prompt_content"])
            MGF.create_generator.return_value = generator
            out = pm.get_generated_metadata_data_aware(MagicMock(), _cfg(), "cat.sch.t")
        assert len(out) == 3
        assert MGF.create_generator.call_count == 1
        assert generator.get_responses.call_count == 3
        # One sample read for the table, not one per chunk.
        assert pool.call_count == 1
        # Responses carry their chunk's real column names.
        assert [r._source_columns for r in out] == [["a", "b"], ["c", "d"], ["e", "f"]]
        # All chunk prompts share one TableContext.
        ctxs = {id(c.kwargs["table_context"]) for c in PF.create_prompt.call_args_list}
        assert len(ctxs) == 1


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


# ---------------------------------------------------------------------------
# One sample read per table; per-chunk row selection in pandas
# ---------------------------------------------------------------------------


class TestSamplePool(_ProcessingStubs):
    def _df(self, columns, pool_pdf):
        df = MagicMock()
        df.columns = columns
        df.dtypes = [(c, "string") for c in columns]
        df.select.return_value = df
        df.sample.return_value.limit.return_value.collect.return_value = [
            tuple(r) for r in pool_pdf.itertuples(index=False)
        ]
        df.limit.return_value.collect.return_value = [
            tuple(r) for r in pool_pdf.head(3).itertuples(index=False)
        ]
        return df

    def test_one_collect_for_whole_table(self):
        import pandas as pd

        pm = self.pm
        pool = pd.DataFrame({c: [str(i) for i in range(40)] for c in "abcdef"})
        df = self._df(list("abcdef"), pool)
        cfg = _cfg(sample_size=5, limit_prompt_based_on_cell_len=False)
        with patch.object(pm, "determine_sampling_ratio", return_value=0.01):
            out = pm.sample_table_pdf(df, 1_000_000, cfg)
        assert df.sample.call_count == 1
        assert df.sample.return_value.limit.return_value.collect.call_count == 1
        assert list(out.columns) == list("abcdef")

    def test_federation_uses_limit_not_sample(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": list("xyz")}))
        cfg = _cfg(sample_size=3, federation_mode=True, limit_prompt_based_on_cell_len=False)
        pm.sample_table_pdf(df, 0, cfg)
        df.sample.assert_not_called()
        df.limit.assert_called_once_with(3)

    def test_small_table_uses_limit(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": list("xy")}))
        cfg = _cfg(sample_size=5, limit_prompt_based_on_cell_len=False)
        pm.sample_table_pdf(df, 2, cfg)
        df.sample.assert_not_called()
        df.limit.assert_called_once_with(5)

    def test_short_random_pool_falls_back_to_first_rows(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": ["x"]}))
        cfg = _cfg(sample_size=5, limit_prompt_based_on_cell_len=False)
        with patch.object(pm, "determine_sampling_ratio", return_value=0.001):
            pm.sample_table_pdf(df, 10_000, cfg)
        df.limit.assert_called_once_with(5)

    def test_sample_size_zero_runs_no_query(self):
        pm = self.pm
        df = MagicMock()
        df.columns = ["a", "b"]
        out = pm.sample_table_pdf(df, 100, _cfg(sample_size=0))
        assert list(out.columns) == ["a", "b"] and len(out) == 0
        df.sample.assert_not_called()
        df.limit.assert_not_called()

    def test_string_columns_capped_before_collect(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": [str(i) for i in range(40)]}))
        df.dtypes = [("a", "string"), ("n", "int")]
        cfg = _cfg(sample_size=5, limit_prompt_based_on_cell_len=True, word_limit_per_cell=200)
        with patch.object(pm, "expr") as expr_, \
             patch.object(pm, "determine_sampling_ratio", return_value=0.1):
            pm.sample_table_pdf(df, 1000, cfg)
        assert expr_.call_count == 1
        assert "substring(`a`, 1, 4000)" in expr_.call_args[0][0]

    @pytest.mark.parametrize("sample_size,ncols,expected", [
        (5, 10, 100),          # sample_size*20 for normal tables
        (50, 25, 1000),
        (50, 100, 500),        # cell budget: 50k / 100 cols
        (50, 5000, 250),       # floor of sample_size*5
    ])
    def test_pool_size_bounded_by_cell_budget(self, sample_size, ncols, expected):
        assert self.pm._sample_pool_rows(sample_size, ncols) == expected

    def test_uncapped_cells_use_minimal_pool(self):
        assert self.pm._sample_pool_rows(50, 10, cells_capped=False) == 250

    def test_fraction_sized_to_pool_not_larger(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": [str(i) for i in range(40)]}))
        cfg = _cfg(sample_size=5, limit_prompt_based_on_cell_len=True)
        with patch.object(pm, "determine_sampling_ratio", return_value=0.5) as ratio:
            pm.sample_table_pdf(df, 1_000_000, cfg)
        assert ratio.call_args[0] == (1_000_000, 120)   # pool 100 rows * 1.2

    def test_collect_failure_falls_back_to_limit(self):
        import pandas as pd

        pm = self.pm
        df = self._df(["a"], pd.DataFrame({"a": [str(i) for i in range(40)]}))
        df.sample.return_value.limit.return_value.collect.side_effect = RuntimeError("x")
        cfg = _cfg(sample_size=3, limit_prompt_based_on_cell_len=False)
        with patch.object(pm, "determine_sampling_ratio", return_value=0.5):
            out = pm.sample_table_pdf(df, 1000, cfg)
        df.limit.assert_called_once_with(3)
        assert len(out) == 3

    def test_chunk_column_names(self):
        assert self.pm.chunk_column_names(list("abcde"), 2) == [["a", "b"], ["c", "d"], ["e"]]
        assert self.pm.chunk_column_names([], 2) == []


class TestSelectChunkRows(_ProcessingStubs):
    """Parity with the old Spark rule: keep rows whose null count over the chunk's
    columns is below max(1, ncols // 2); if fewer than sample_size remain, take the
    first rows regardless of nulls."""

    @staticmethod
    def _reference(pool, cols, n):
        sub = pool[cols]
        threshold = max(1, len(cols) // 2)
        keep = [i for i in range(len(sub))
                if sum(v is None for v in sub.iloc[i]) < threshold]
        if len(keep) < n:
            return sub.head(n).reset_index(drop=True)
        return sub.iloc[keep[:n]].reset_index(drop=True)

    def test_parity_with_reference_rule(self):
        import numpy as np
        import pandas as pd

        rng = np.random.default_rng(7)
        cols = [f"c{i}" for i in range(6)]
        data = {c: [None if rng.random() < 0.45 else f"v{j}" for j in range(200)] for c in cols}
        pool = pd.DataFrame(data, dtype=object)
        for chunk in (cols[:2], cols[2:5], cols[5:], cols):
            for n in (1, 5, 50):
                got = self.pm.select_chunk_rows(pool, chunk, n)
                pd.testing.assert_frame_equal(got, self._reference(pool, chunk, n))

    def test_falls_back_when_too_many_nulls(self):
        import pandas as pd

        pool = pd.DataFrame({"a": [None] * 10, "b": [None] * 10})
        got = self.pm.select_chunk_rows(pool, ["a", "b"], 5)
        assert len(got) == 5

    def test_only_chunk_columns_returned(self):
        import pandas as pd

        pool = pd.DataFrame({"a": ["1"] * 8, "b": ["2"] * 8, "c": ["3"] * 8})
        assert list(self.pm.select_chunk_rows(pool, ["b"], 3).columns) == ["b"]


class TestPromptAcceptsPandas:
    def test_pandas_input_copied_not_collected(self):
        import pandas as pd
        from dbxmetagen.prompts import _as_pandas

        pdf = pd.DataFrame({"a": ["x"]})
        out = _as_pandas(pdf)
        out["a"] = "changed"
        assert pdf["a"][0] == "x"

    def test_spark_input_collected(self):
        from dbxmetagen.prompts import _as_pandas

        sdf = MagicMock()
        _as_pandas(sdf)
        sdf.toPandas.assert_called_once()


# ---------------------------------------------------------------------------
# Control table: one completion write, matched by ownership not _run_id
# ---------------------------------------------------------------------------


class TestControlTableWrites(_ProcessingStubs):
    def _sql_for(self, fn, *args, **cfg_kw):
        pm = self.pm
        cfg = _cfg(run_id="run-new", control_table="ctrl_{}", **cfg_kw)
        spark = MagicMock()
        with patch.object(pm, "SparkSession") as SS, \
             patch.object(pm, "get_current_user", return_value="u@example.com"), \
             patch.object(pm, "sanitize_user_identifier", return_value="u"):
            SS.builder.getOrCreate.return_value = spark
            fn("cat.sch.t", cfg, *args)
        return " ".join(spark.sql.call_args[0][0].split())

    def test_completed_matches_rows_from_earlier_runs(self):
        sql = self._sql_for(self.pm.mark_table_completed)
        assert "_run_id = 'run-new'" in sql.split("WHERE")[0]  # stamped in SET
        assert "_run_id" not in sql.split("WHERE")[1]          # not a filter
        assert "_deleted_at = current_timestamp()" in sql
        assert "_status = 'completed'" in sql
        assert "table_name = 'cat.sch.t'" in sql

    def test_completed_with_task_id_scoped_to_claim_owner(self):
        sql = self._sql_for(self.pm.mark_table_completed, task_id="task-1")
        assert "(_claimed_by = 'task-1' OR _claimed_by IS NULL)" in sql

    def test_completed_without_task_id_has_no_claim_filter(self):
        sql = self._sql_for(self.pm.mark_table_completed, task_id=None)
        assert "_claimed_by =" not in sql.split("WHERE")[1]

    def test_failed_matches_rows_from_earlier_runs_and_keeps_claim(self):
        sql = self._sql_for(self.pm.mark_table_failed, "boom 'quoted'", task_id="task-1")
        where = sql.split("WHERE")[1]
        assert "_run_id" not in where
        assert "_status = 'failed'" in sql
        assert "_claimed_by = NULL" not in sql   # claim is kept on failure
        assert "boom ''quoted''" in sql

    def test_log_metadata_generation_does_not_touch_control_table(self):
        pm = self.pm
        df = MagicMock()
        df.withColumn.return_value = df
        with patch.object(pm, "run_log_table_ddl"), \
             patch.object(pm, "mark_as_deleted") as mad:
            pm.log_metadata_generation(df, _cfg(), "cat.sch.t", "/Volumes/x")
        mad.assert_not_called()
        df.write.mode.return_value.option.return_value.saveAsTable.assert_called_once()


class TestNoRedundantMaterializations(_ProcessingStubs):
    def test_summarize_counts_once(self):
        pm = self.pm
        table_df = MagicMock()
        table_df.count.return_value = 1
        assert pm.summarize_table_content(table_df, _cfg(), "cat.sch.t") is table_df
        assert table_df.count.call_count == 1

    def test_tsv_export_writes_no_staging_table(self, tmp_path):
        pm = self.pm
        df = MagicMock()
        cfg = _cfg(volume_name="vol", log_timestamp="20260101000000")
        with patch.object(pm, "create_folder_if_not_exists"), \
             patch.object(pm, "get_current_user", return_value="u@example.com"), \
             patch.object(pm, "sanitize_user_identifier", return_value="u"), \
             patch.object(pm, "output_df_pandas_to_tsv"), \
             patch("builtins.open", MagicMock()), \
             patch.dict(sys.modules, {"databricks.sdk": MagicMock()}):
            pm._export_table_to_tsv(df, cfg)
        df.write.mode.assert_not_called()
        df.count.assert_not_called()


# ---------------------------------------------------------------------------
# Review TSV: appended locally per table, uploaded every K tables + at run end
# ---------------------------------------------------------------------------


class TestReviewTsvFlush(_ProcessingStubs):
    def _export(self, cfg, n, tmp_path, files_client):
        import pandas as pd

        pm = self.pm
        local = tmp_path / "review.tsv"

        def fake_to_tsv(df, path):
            pd.DataFrame({"x": [1]}).to_csv(local, sep="\t", mode="a",
                                            header=not local.exists(), index=False)

        with patch.object(pm, "get_current_user", return_value="u@example.com"), \
             patch.object(pm, "sanitize_user_identifier", return_value="u"), \
             patch.object(pm, "output_df_pandas_to_tsv", side_effect=fake_to_tsv), \
             patch.object(pm, "_get_files_client", return_value=files_client):
            for _ in range(n):
                pm._export_table_to_tsv(MagicMock(), cfg)
            # Point the pending local path at our temp file for flushing.
            cfg._review_tsv_pending = (str(local), cfg._review_tsv_pending[1])
            pm.flush_review_tsv(cfg)
        return local

    def test_upload_once_at_end_for_few_tables(self, tmp_path):
        files = MagicMock()
        cfg = _cfg(volume_name="vol", log_timestamp="20260101000000")
        local = self._export(cfg, 3, tmp_path, files)
        assert files.files.upload.call_count == 1
        assert local.read_text().count("x\n") == 1  # single header
        assert local.read_text().count("1\n") == 3

    def test_periodic_flush_for_many_tables(self, tmp_path):
        pm = self.pm
        files = MagicMock()
        cfg = _cfg(volume_name="vol", log_timestamp="20260101000000")
        with patch.object(pm, "_REVIEW_TSV_FLUSH_EVERY", 2), \
             patch("builtins.open", MagicMock()):
            # Periodic flushes inside the loop read the (mocked) local file.
            with patch.object(pm, "get_current_user", return_value="u@example.com"), \
                 patch.object(pm, "sanitize_user_identifier", return_value="u"), \
                 patch.object(pm, "output_df_pandas_to_tsv"), \
                 patch.object(pm, "_get_files_client", return_value=files):
                for _ in range(5):
                    pm._export_table_to_tsv(MagicMock(), cfg)
                pm.flush_review_tsv(cfg)
        # flushes after tables 2 and 4, then the final flush for table 5
        assert files.files.upload.call_count == 3

    def test_flush_is_noop_when_nothing_pending(self):
        files = MagicMock()
        with patch.object(self.pm, "_get_files_client", return_value=files):
            assert self.pm.flush_review_tsv(_cfg()) is False
        files.files.upload.assert_not_called()

    def test_upload_failure_falls_back_and_never_raises(self, tmp_path):
        pm = self.pm
        local = tmp_path / "r.tsv"
        local.write_text("a\n1\n")
        target = tmp_path / "out" / "r.tsv"
        cfg = _cfg()
        cfg._review_tsv_pending = (str(local), str(target))
        cfg._review_tsv_unflushed = 1
        files = MagicMock()
        files.files.upload.side_effect = RuntimeError("no files api")
        with patch.object(pm, "_get_files_client", return_value=files):
            assert pm.flush_review_tsv(cfg) is True
        assert target.read_text() == "a\n1\n"
        assert cfg._review_tsv_unflushed == 0


class TestRunLevelFlush(_ProcessingStubs):
    def test_flush_runs_even_when_a_table_raises_out_of_the_loop(self):
        pm = self.pm
        cfg = _cfg(table_names=["cat.sch.t"], control_table=None, reviewable_output_format="tsv")
        with patch.object(pm, "SparkSession"), \
             patch.object(pm, "validate_optional_tables"), \
             patch.object(pm, "_check_federation_guard"), \
             patch.object(pm, "table_exists_uc", return_value=True), \
             patch.object(pm, "process_and_add_ddl", side_effect=RuntimeError("x")), \
             patch.object(pm, "write_to_log_table", side_effect=KeyboardInterrupt), \
             patch.object(pm, "flush_review_tsv") as flush:
            with pytest.raises(KeyboardInterrupt):
                pm.generate_and_persist_metadata(cfg)
        flush.assert_called_once_with(cfg)
        assert cfg.log_timestamp


class TestPoolPreservesValues(_ProcessingStubs):
    def test_nullable_int_column_stays_exact_int(self):
        pm = self.pm
        big = 2**60 + 7
        df = MagicMock()
        df.collect.return_value = [(big, "a"), (None, "b"), (3, None)]
        pdf = pm._collect_object_pdf(df, ["id", "s"])
        picked = pm.select_chunk_rows(pdf, ["id", "s"], 1)
        assert picked["id"][0] == big and type(picked["id"][0]) is int
        assert str(picked["id"][0]) == str(big)  # no "1.15e18" / ".0" rendering
        assert pdf["id"][1] is None


class TestReviewFollowups(_ProcessingStubs):
    def test_nan_is_a_value_not_a_null(self):
        import pandas as pd

        pool = pd.DataFrame({"x": [float("nan")] * 6, "y": [float("nan")] * 6}, dtype=object)
        got = self.pm.select_chunk_rows(pool, ["x", "y"], 3)
        assert len(got) == 3  # all rows qualify; NaN doubles aren't nulls

    def test_validation_error_retryable_even_if_output_mentions_markers(self):
        from pydantic import BaseModel, ValidationError
        from dbxmetagen.error_handling import is_retryable

        class M(BaseModel):
            n: int

        with pytest.raises(ValidationError) as ei:
            M(n="this table does not exist, unauthorized")
        assert is_retryable(ei.value)


class TestRegisteredModelNameRejected:
    @pytest.mark.parametrize("value", ["default", "", None, "none", "NULL"])
    def test_default_values_accepted(self, value):
        from dbxmetagen.config import MetadataConfig

        MetadataConfig(skip_yaml_loading=True, catalog_name="c", registered_model_name=value)

    def test_other_value_fails_at_config_time_with_guidance(self):
        from dbxmetagen.config import MetadataConfig

        with pytest.raises(ValueError, match="Set 'model' to the serving endpoint"):
            MetadataConfig(skip_yaml_loading=True, catalog_name="c",
                           registered_model_name="catalog.schema.my_model")

"""Tests for column-description alignment in metadata generation (issue #194).

LLM column descriptions used to be paired to columns BY POSITION
(`zip(response.columns, response.column_contents)`), so a single duplicated/dropped
entry silently misaligned an entire table. These tests cover the name-keyed
resolver (`_resolve_column_content_pairs`) and the refuse-on-mismatch behavior of
`append_column_rows`.
"""
import logging
import sys

import pytest

PROC_LOGGER = "dbxmetagen.processing"


@pytest.fixture(scope="module")
def proc_mod():
    """Import ``dbxmetagen.processing`` with the REAL ``metadata_generator`` loaded.

    ``append_column_rows`` does ``isinstance(x, PIColumnContent)``; the default
    conftest stub replaces ``PIColumnContent`` with a MagicMock *instance* (not a
    type), which would raise ``TypeError`` in that isinstance. Loading the real
    module first means ``install_processing_stubs`` leaves it alone (it only stubs
    modules not already imported).
    """
    from conftest import install_processing_stubs, uninstall_processing_stubs

    had_mg = "dbxmetagen.metadata_generator" in sys.modules
    import dbxmetagen.metadata_generator as mg  # noqa: F401  (real classes)

    saved = install_processing_stubs()
    sys.modules.pop("dbxmetagen.processing", None)
    import dbxmetagen.processing as processing

    try:
        yield processing, mg
    finally:
        uninstall_processing_stubs(saved)
        if not had_mg:
            sys.modules.pop("dbxmetagen.metadata_generator", None)
            import dbxmetagen as _pkg
            for attr in ("metadata_generator", "processing"):
                if hasattr(_pkg, attr):
                    delattr(_pkg, attr)


class _Resp:
    """Lightweight stand-in for a CommentResponse/PIResponse."""

    def __init__(self, columns, column_contents, source_columns=None, presidio_results=None):
        self.columns = list(columns)
        self.column_contents = list(column_contents)
        self._source_columns = source_columns
        self.presidio_results = presidio_results


def _cfg(base_config_kwargs, mode="comment"):
    from dbxmetagen.config import MetadataConfig

    return MetadataConfig(**{**base_config_kwargs, "mode": mode})


# --------------------------------------------------------------------------- #
# _resolve_column_content_pairs -- the pure name/position resolution logic
# --------------------------------------------------------------------------- #
class TestResolveColumnContentPairs:
    def test_happy_path_matches_positionally_and_by_name(self, proc_mod):
        proc, _ = proc_mod
        real = [f"col_{i:02d}" for i in range(4)]
        resp = _Resp(real, [f"d{i}" for i in range(4)], source_columns=real)
        pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", real)
        assert pairs == [("col_00", "d0"), ("col_01", "d1"),
                         ("col_02", "d2"), ("col_03", "d3")]

    def test_length_mismatch_refuses(self, proc_mod, caplog):
        """Issue #194 repro: 16 names, 17 contents (a dup) -> refuse, not shift."""
        proc, _ = proc_mod
        real = [f"col_{i:02d}" for i in range(16)]
        contents = [f"desc for {c}" for c in real]
        contents.insert(6, "desc for col_05 (near-duplicate)")  # 17 contents
        resp = _Resp(real, contents, source_columns=real)
        with caplog.at_level(logging.ERROR, logger=PROC_LOGGER):
            pairs = proc._resolve_column_content_pairs(resp, "cat.sch.wide", real)
        assert pairs is None
        assert any("count mismatch" in r.message and "cat.sch.wide" in r.message
                   for r in caplog.records)

    def test_duplicate_returned_name_refuses(self, proc_mod, caplog):
        proc, _ = proc_mod
        resp = _Resp(["a", "a", "b"], ["d0", "d1", "d2"], source_columns=["a", "b", "c"])
        with caplog.at_level(logging.ERROR, logger=PROC_LOGGER):
            pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", ["a", "b", "c"])
        assert pairs is None
        assert any("Duplicate returned column name" in r.message for r in caplog.records)

    def test_wrong_column_list_reports_phantom_and_undescribed(self, proc_mod, caplog):
        """Counts match but 5 of 7 returned names are not real columns."""
        proc, _ = proc_mod
        real = [f"c{i}" for i in range(11)]
        returned = ["c0", "c1", "ghost1", "ghost2", "ghost3", "ghost4", "ghost5"]
        contents = [f"d_{n}" for n in returned]
        resp = _Resp(returned, contents, source_columns=real)
        with caplog.at_level(logging.WARNING, logger=PROC_LOGGER):
            pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", real)
        # Only the two real matches are written, keyed on the real column names.
        assert pairs == [("c0", "d_c0"), ("c1", "d_c1")]
        msgs = " ".join(r.message for r in caplog.records)
        assert "not columns of the table" in msgs        # phantom reported
        assert "no description" in msgs                  # undescribed reported

    def test_case_and_whitespace_insensitive_match(self, proc_mod):
        proc, _ = proc_mod
        real = ["OrderId", "Amount"]
        resp = _Resp([" orderid ", "AMOUNT"], ["desc_id", "desc_amt"], source_columns=real)
        pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", real)
        # keyed on the canonical (real) names
        assert pairs == [("OrderId", "desc_id"), ("Amount", "desc_amt")]

    def test_no_source_columns_falls_back_to_positional(self, proc_mod):
        proc, _ = proc_mod
        resp = _Resp(["x", "y"], ["dx", "dy"], source_columns=None)
        pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", None)
        assert pairs == [("x", "dx"), ("y", "dy")]

    def test_no_source_columns_still_refuses_on_mismatch(self, proc_mod):
        proc, _ = proc_mod
        resp = _Resp(["x", "y", "z"], ["dx", "dy"], source_columns=None)
        assert proc._resolve_column_content_pairs(resp, "cat.sch.t", None) is None

    def test_missing_column_reported_when_model_drops_one(self, proc_mod, caplog):
        proc, _ = proc_mod
        real = ["a", "b", "c"]
        resp = _Resp(["a", "c"], ["da", "dc"], source_columns=real)
        with caplog.at_level(logging.WARNING, logger=PROC_LOGGER):
            pairs = proc._resolve_column_content_pairs(resp, "cat.sch.t", real)
        assert pairs == [("a", "da"), ("c", "dc")]  # 'b' left out, not misassigned
        assert any("no description" in r.message and "['b']" in r.message
                   for r in caplog.records)


# --------------------------------------------------------------------------- #
# append_column_rows -- wrapper wiring (row construction / refuse path)
# --------------------------------------------------------------------------- #
class TestAppendColumnRows:
    def test_refuse_writes_no_rows(self, proc_mod, base_config_kwargs):
        proc, _ = proc_mod
        cfg = _cfg(base_config_kwargs, mode="comment")
        resp = _Resp(["a", "b"], ["da"], source_columns=["a", "b"])  # mismatch
        out = proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t")
        assert out == []

    def test_comment_rows_keyed_on_real_names(self, proc_mod, base_config_kwargs, monkeypatch):
        proc, _ = proc_mod
        # Make Row(...) return the kwargs dict so we can inspect the wiring
        monkeypatch.setattr(proc, "Row", lambda **kw: kw)
        cfg = _cfg(base_config_kwargs, mode="comment")
        real = ["OrderId", "Amount"]
        resp = _Resp(["orderid", "amount"], ["desc_id", "desc_amt"], source_columns=real)
        rows = proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t")
        assert [(r["column_name"], r["column_content"]) for r in rows] == [
            ("OrderId", "desc_id"),
            ("Amount", "desc_amt"),
        ]

    def test_comment_phantom_names_not_written(self, proc_mod, base_config_kwargs, monkeypatch):
        proc, _ = proc_mod
        monkeypatch.setattr(proc, "Row", lambda **kw: kw)
        cfg = _cfg(base_config_kwargs, mode="comment")
        real = ["c0", "c1", "c2"]
        resp = _Resp(["c0", "ghost", "c2"], ["d0", "dg", "d2"], source_columns=real)
        rows = proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t")
        names = [r["column_name"] for r in rows]
        assert names == ["c0", "c2"]           # ghost dropped, c1 undescribed
        assert "ghost" not in names

    def test_pi_rows_resolved_by_name(self, proc_mod, base_config_kwargs, monkeypatch):
        proc, _ = proc_mod
        monkeypatch.setattr(proc, "Row", lambda **kw: kw)
        cfg = _cfg(base_config_kwargs, mode="pi")
        real = ["ssn_col", "name_col"]
        # Model echoes DIFFERENT-CASE names in a DIFFERENT order than the table. Old positional
        # code would key rows on the model's cased echoes ("NAME_COL"/"SSN_COL"); name-keying must
        # key on the REAL columns ("ssn_col"/"name_col") and map content to them by name. This makes
        # the test discriminate (it fails on the old positional behavior), not just pass trivially.
        resp = _Resp(
            ["NAME_COL", "SSN_COL"],
            [{"classification": "pi", "type": "PERSON", "confidence": 0.80},
             {"classification": "pi", "type": "SSN", "confidence": 0.95}],
            source_columns=real,
        )
        rows = proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t")
        by_name = {r["column_name"]: r for r in rows}
        assert set(by_name) == {"ssn_col", "name_col"}   # keyed on REAL names, not the model's case
        assert by_name["ssn_col"]["type"] == "SSN"
        assert by_name["name_col"]["type"] == "PERSON"

    def test_pi_mismatch_refused(self, proc_mod, base_config_kwargs):
        proc, _ = proc_mod
        cfg = _cfg(base_config_kwargs, mode="pi")
        contents = [{"classification": "pi", "type": "SSN", "confidence": 0.9}]
        resp = _Resp(["a", "b"], contents, source_columns=["a", "b"])  # 2 names, 1 content
        assert proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t") == []


# --------------------------------------------------------------------------- #
# _source_columns PrivateAttr on the real response model
# --------------------------------------------------------------------------- #
class TestSourceColumnsPrivateAttr:
    def test_settable_and_hidden_from_schema_and_dump(self):
        from dbxmetagen.metadata_generator import CommentResponse

        r = CommentResponse.model_validate(
            {"table": "t", "columns": ["c1", "c2"], "column_contents": ["d1", "d2"]}
        )
        # default None, settable, readable
        assert r._source_columns is None
        r._source_columns = ["c1", "c2"]
        assert r._source_columns == ["c1", "c2"]
        # not part of the serialized data nor the JSON schema sent to the model
        assert "_source_columns" not in r.model_dump()
        assert "_source_columns" not in CommentResponse.model_json_schema().get("properties", {})

    def test_does_not_trip_extra_forbid(self):
        """Setting the private attr after construction must not conflict with extra=forbid."""
        from dbxmetagen.metadata_generator import PIResponse

        r = PIResponse.model_validate(
            {"table": "t", "columns": ["c1"],
             "column_contents": [{"classification": "pi", "type": "SSN", "confidence": 0.9}]}
        )
        r._source_columns = ["c1"]
        assert r._source_columns == ["c1"]


# --------------------------------------------------------------------------- #
# Column coverage: a refused/partial chunk must surface in table_processing_log
# --------------------------------------------------------------------------- #
class TestColumnCoverage:
    def test_refused_chunk_recorded_as_missing(self, proc_mod, base_config_kwargs):
        """The 25-names / 24-descriptions case: whole chunk dropped, counted, not silent."""
        proc, _ = proc_mod
        cfg = _cfg(base_config_kwargs)
        cov = proc._new_column_coverage()
        ok = _Resp(["a", "b"], ["da", "db"], source_columns=["a", "b"])
        names = [f"c{i}" for i in range(25)]
        bad = _Resp(names, [f"d{i}" for i in range(24)], source_columns=names)
        rows = proc.append_column_rows(cfg, [], "cat.sch.t", ok, "cat.sch.t", coverage=cov)
        rows = proc.append_column_rows(cfg, rows, "cat.sch.t", bad, "cat.sch.t", coverage=cov)
        assert len(rows) == 2
        assert cov["expected"] == 27
        assert cov["written"] == 2
        assert cov["refused_chunks"] == 1
        assert cov["missing"] == names

    def test_undescribed_columns_recorded(self, proc_mod, base_config_kwargs):
        proc, _ = proc_mod
        cfg = _cfg(base_config_kwargs)
        cov = proc._new_column_coverage()
        resp = _Resp(["A", "ghost"], ["da", "dg"], source_columns=["a", "b"])
        proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t", coverage=cov)
        assert cov == {"expected": 2, "written": 1, "refused_chunks": 0, "missing": ["b"]}

    def test_no_source_columns_leaves_coverage_untouched(self, proc_mod, base_config_kwargs):
        proc, _ = proc_mod
        cfg = _cfg(base_config_kwargs)
        cov = proc._new_column_coverage()
        resp = _Resp(["a"], ["da"])
        proc.append_column_rows(cfg, [], "cat.sch.t", resp, "cat.sch.t", coverage=cov)
        assert cov["expected"] == 0

    def test_status_downgraded_and_fields_added(self, proc_mod):
        proc, _ = proc_mod
        cov = {"expected": 120, "written": 95, "refused_chunks": 1,
               "missing": [f"c{i}" for i in range(25)]}
        log = {}
        status = proc._apply_column_coverage("Table processed (DDL not applied - review mode)", log, cov)
        assert status.startswith("Partial success - 25 of 120 columns got no metadata")
        assert "malformed model output in 1 chunk(s)" in status
        assert log["columns_expected"] == 120
        assert log["columns_missing"] == 25
        assert log["missing_columns"].startswith("c0, c1")

    def test_full_coverage_keeps_status_but_logs_counts(self, proc_mod):
        proc, _ = proc_mod
        cov = {"expected": 10, "written": 10, "refused_chunks": 0, "missing": []}
        log = {}
        assert proc._apply_column_coverage("Table processed", log, cov) == "Table processed"
        assert log == {"columns_expected": 10, "columns_missing": 0, "missing_columns": ""}

    def test_combines_with_existing_partial_status(self, proc_mod):
        proc, _ = proc_mod
        cov = {"expected": 4, "written": 3, "refused_chunks": 0, "missing": ["d"]}
        status = proc._apply_column_coverage("Partial success - 2 DDL statements failed", {}, cov)
        assert status.startswith("Partial success - 1 of 4 columns")
        assert status.endswith("; 2 DDL statements failed")
        assert status.count("Partial success") == 1

    def test_no_coverage_is_noop(self, proc_mod):
        proc, _ = proc_mod
        log = {}
        assert proc._apply_column_coverage("Table processed", log, None) == "Table processed"
        assert log == {}

    def test_missing_names_truncated(self, proc_mod, monkeypatch):
        proc, _ = proc_mod
        monkeypatch.setattr(proc, "_MAX_MISSING_COLUMNS_LOGGED", 3)
        cov = {"expected": 5, "written": 0, "refused_chunks": 1,
               "missing": ["a", "b", "c", "d", "e"]}
        log = {}
        proc._apply_column_coverage("Table processed", log, cov)
        assert log["columns_missing"] == 5
        assert log["missing_columns"] == "a, b, c, ... (+2 more)"


class TestCoverageReachesProcessingLog:
    """End to end through generate_and_persist_metadata: the log row carries the gap."""

    def _run(self, proc, monkeypatch, coverage_by_table):
        from types import SimpleNamespace

        written = []

        def fake_process(config, table):
            dfs = {"comment_column_df": object(), "comment_table_df": object()}
            if table in coverage_by_table:
                dfs[proc._COLUMN_COVERAGE_KEY] = coverage_by_table[table]
            return dfs

        monkeypatch.setattr(proc, "validate_optional_tables", lambda *a, **k: None)
        monkeypatch.setattr(proc, "table_exists_uc", lambda *a, **k: True)
        monkeypatch.setattr(proc, "process_and_add_ddl", fake_process)
        monkeypatch.setattr(proc, "create_and_persist_ddl", lambda *a, **k: None)
        monkeypatch.setattr(proc, "write_to_log_table", lambda d, name: written.append((d, name)))
        cfg = SimpleNamespace(
            table_names=list(coverage_by_table) + ["cat.sch.clean"],
            federation_mode=True, use_customer_context=False, allow_manual_override=False,
            control_table=None, mode="comment", apply_ddl=False, apply_tags=False,
            current_user="someone@example.com", catalog_name="cat", schema_name="out",
            acro_content={}, run_id="98765",
        )
        proc.generate_and_persist_metadata(cfg)
        return {d["full_table_name"]: d for d, _ in written}, {n for _, n in written}

    def test_partial_table_logged_as_partial(self, proc_mod, monkeypatch):
        proc, _ = proc_mod
        cov = {"expected": 50, "written": 25, "refused_chunks": 1,
               "missing": [f"c{i}" for i in range(25)]}
        logs, names = self._run(proc, monkeypatch, {"cat.sch.wide": cov})
        assert names == {"cat.out.table_processing_log"}
        wide = logs["cat.sch.wide"]
        assert wide["status"].startswith("Partial success - 25 of 50 columns")
        assert wide["columns_missing"] == 25
        assert wide["columns_expected"] == 50
        assert wide["run_id"] == "98765"
        # A table without coverage info (e.g. mocked) keeps the normal status, no fields.
        clean = logs["cat.sch.clean"]
        assert clean["status"] == "Table processed (DDL not applied - review mode)"
        assert "columns_missing" not in clean


class TestCoverageReturnedInResult:
    """process_and_add_ddl hands the table's coverage back in its result dict."""

    def _run(self, proc, monkeypatch, mode):
        from types import SimpleNamespace

        def fake_review(config, table, coverage=None):
            if coverage is not None:
                proc._record_column_coverage(coverage, ["a", "b", "c"], None)
            return object(), object()

        monkeypatch.setattr(proc, "review_and_generate_metadata", fake_review)
        monkeypatch.setattr(proc, "split_and_hardcode_df", lambda df, cfg: df)
        monkeypatch.setattr(proc, "add_ddl_to_dfs", lambda *a, **k: {f"{mode}_table_df": object()})
        cfg = SimpleNamespace(mode=mode, allow_manual_override=False)
        return proc.process_and_add_ddl(cfg, "cat.sch.t")

    def test_comment_mode_carries_coverage(self, proc_mod, monkeypatch):
        proc, _ = proc_mod
        dfs = self._run(proc, monkeypatch, "comment")
        cov = dfs[proc._COLUMN_COVERAGE_KEY]
        assert cov["expected"] == 3 and cov["missing"] == ["a", "b", "c"]
        assert cov["refused_chunks"] == 1

    def test_each_call_gets_a_fresh_accumulator(self, proc_mod, monkeypatch):
        proc, _ = proc_mod
        first = self._run(proc, monkeypatch, "pi")[proc._COLUMN_COVERAGE_KEY]
        second = self._run(proc, monkeypatch, "pi")[proc._COLUMN_COVERAGE_KEY]
        assert first is not second
        assert second["expected"] == 3

    def test_domain_mode_has_no_coverage(self, proc_mod, monkeypatch):
        proc, _ = proc_mod
        dfs = self._run(proc, monkeypatch, "domain")
        assert proc._COLUMN_COVERAGE_KEY not in dfs

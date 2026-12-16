"""Cleanup branch for switching an output schema to ontology_bundle='none'."""

from unittest.mock import MagicMock, patch

from dbxmetagen.ontology import cleanup_disabled_ontology


def _spark(existing=("ontology_entities", "ontology_column_properties", "ontology_relationships",
                     "graph_edges", "metadata_documents")):
    spark = MagicMock()
    spark.catalog.tableExists.side_effect = lambda fq: fq.split(".")[-1] in existing
    spark.sql.return_value.collect.return_value = [MagicMock(c=3)]
    return spark


def _sqls(spark):
    return [c.args[0] for c in spark.sql.call_args_list]


@patch("dbxmetagen.knowledge_graph.merge_edges")
def test_scoped_run_deletes_scoped_rows_keeps_locks_and_skips_edge_sweep(merge):
    spark = _spark()
    out = cleanup_disabled_ontology(spark, "c", "s", ["c.src.orders", "c.src2.*"])
    sqls = _sqls(spark)
    ent_del = [q for q in sqls if q.startswith("DELETE FROM c.s.ontology_entities")]
    cp_del = [q for q in sqls if q.startswith("DELETE FROM c.s.ontology_column_properties")]
    assert len(ent_del) == 1 and len(cp_del) == 1
    for q in ent_del + cp_del:
        assert "COALESCE(auto_discovered, TRUE) = TRUE" in q
    assert "'c.src.orders'" in ent_del[0] and "LIKE 'c.src2.%'" in ent_del[0]
    assert "table_name IN ('c.src.orders')" in cp_del[0] and "table_name LIKE 'c.src2.%'" in cp_del[0]
    merge.assert_not_called()
    assert out["ontology_edges_swept"] is False and out["edge_sweep_skipped_reason"]
    assert not [q for q in sqls if q.startswith("DELETE FROM c.s.ontology_relationships")]
    doc_del = [q for q in sqls if q.startswith("DELETE FROM c.s.metadata_documents")]
    assert len(doc_del) == 1 and "doc_type = 'entity'" in doc_del[0] and "NOT IN" in doc_del[0]


@patch("dbxmetagen.knowledge_graph.merge_edges")
def test_whole_schema_run_sweeps_ontology_edges(merge):
    spark = _spark()
    out = cleanup_disabled_ontology(spark, "c", "s", None)
    merge.assert_called_once()
    args, kwargs = merge.call_args
    assert args[1] == "c.s.graph_edges" and args[3] == "ontology" and kwargs["sweep_stale"] is True
    cp_del = [q for q in _sqls(spark) if q.startswith("DELETE FROM c.s.ontology_column_properties")]
    assert cp_del == ["DELETE FROM c.s.ontology_column_properties WHERE COALESCE(auto_discovered, TRUE) = TRUE"]
    assert out["ontology_edges_swept"] is True
    rel_del = [q for q in _sqls(spark) if q.startswith("DELETE FROM c.s.ontology_relationships")]
    assert len(rel_del) == 1 and "'bundle'" in rel_del[0]


@patch("dbxmetagen.knowledge_graph.merge_edges")
def test_fresh_schema_without_ontology_tables_is_noop(merge):
    spark = _spark(existing=())
    out = cleanup_disabled_ontology(spark, "c", "s", None)
    assert _sqls(spark) == []
    merge.assert_not_called()
    assert out["entities_deleted"] == 0 and out["column_properties_deleted"] == 0

"""metadata_documents build must not reference ontology tables that don't exist
(an output schema that runs with ontology_bundle='none' may never create them)."""

from unittest.mock import MagicMock

from dbxmetagen.vector_index import VectorIndexBuilder, VectorIndexConfig


def _merge_sql(existing):
    spark = MagicMock()
    spark.catalog.tableExists.side_effect = lambda fq: fq.split(".")[-1] in existing
    spark.sql.return_value.collect.return_value = [{"cnt": 0}]
    b = VectorIndexBuilder.__new__(VectorIndexBuilder)
    b.spark = spark
    b.config = VectorIndexConfig(catalog_name="c", schema_name="s")
    b.incremental = False
    try:
        b.build_documents_table()
    except Exception:
        pass
    return "\n".join(str(c.args[0]) for c in spark.sql.call_args_list if c.args and "MERGE INTO" in str(c.args[0]))


BASE = {"table_knowledge_base", "column_knowledge_base", "fk_predictions", "profiling_snapshots",
        "metadata_documents"}


def test_no_ontology_tables_no_ontology_refs():
    sql = _merge_sql(BASE)
    assert "MERGE INTO" in sql
    assert "ontology_" not in sql


def test_with_ontology_tables_sections_present():
    sql = _merge_sql(BASE | {"ontology_entities", "ontology_relationships", "ontology_column_properties"})
    assert "Primary entity: " in sql and "Relationships: " in sql and "Column properties: " in sql

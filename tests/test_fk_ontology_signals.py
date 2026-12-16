"""use_ontology_signals=False (and ontology_bundle='none') ignores every ontology-derived FK
signal, including ontology rows already stored by an earlier, ontology-enabled run."""

from unittest.mock import MagicMock, patch

from dbxmetagen.fk_prediction import FKPredictionConfig, FKPredictor


def _predictor(use_signals):
    spark = MagicMock()
    # Ontology tables exist and hold rows (enabled -> none transition).
    rows = [MagicMock(table_name="c.s.child", column_name="cust_id", linked_entity_type="Customer",
                      pk_fqn="c.s.parent.id")]
    spark.sql.return_value.collect.return_value = rows
    spark.table.return_value = MagicMock(columns=["entity_type", "entity_role", "source_columns",
                                                  "source_tables", "confidence", "src_entity_type",
                                                  "dst_entity_type", "source"])
    cfg = FKPredictionConfig(catalog_name="c", schema_name="s", use_ontology_signals=use_signals)
    return FKPredictor(spark, cfg), spark


def _ontology_sql(spark):
    return [c.args[0] for c in spark.sql.call_args_list
            if "ontology_" in str(c.args[0] if c.args else "")]


def test_generators_empty_without_touching_ontology_tables():
    p, spark = _predictor(False)
    p.get_ontology_relationship_candidates()
    p.get_column_property_candidates()
    assert _ontology_sql(spark) == []
    # Both returned the declared empty frame.
    empties = [c for c in spark.createDataFrame.call_args_list if c.args and c.args[0] == []]
    assert len(empties) >= 2


def test_typed_pairs_empty_even_with_stored_rows():
    p, spark = _predictor(False)
    assert p._ontology_typed_column_pairs() == set()
    assert _ontology_sql(spark) == []


def test_typed_pairs_still_read_when_enabled():
    p, spark = _predictor(True)
    p._ontology_typed_column_pairs()
    assert _ontology_sql(spark)


def test_entity_match_neutral_when_off():
    p, spark = _predictor(False)
    cand = MagicMock()
    p.add_entity_match(cand)
    cand.withColumn.assert_any_call("entity_match", cand.withColumn.call_args_list[0].args[1])
    assert cand.withColumn.call_args_list[0].args[0] == "entity_match"
    spark.table.assert_not_called()
    assert _ontology_sql(spark) == []


def test_pk_signal_default_when_off():
    p, spark = _predictor(False)
    cand = MagicMock()
    p.add_pk_signal(cand)
    assert _ontology_sql(spark) == []
    assert cand.withColumn.call_args_list[0].args[0] == "is_pk_a"


@patch("dbxmetagen.fk_prediction.FKPredictor")
@patch("dbxmetagen.processing._check_federation_guard", create=True)
def test_predict_foreign_keys_forces_signals_off_for_none(_guard, mock_pred):
    from dbxmetagen.fk_prediction import predict_foreign_keys
    for bundle in ("none", "OFF"):
        predict_foreign_keys(MagicMock(), "c", "s", ontology_bundle=bundle)
        cfg = mock_pred.call_args.args[1]
        assert cfg.use_ontology_signals is False
    predict_foreign_keys(MagicMock(), "c", "s", ontology_bundle="general")
    assert mock_pred.call_args.args[1].use_ontology_signals is True
    predict_foreign_keys(MagicMock(), "c", "s", ontology_bundle="general", use_ontology_signals=False,
                         ontology_match_bonus_weight=0.0)
    cfg = mock_pred.call_args.args[1]
    assert cfg.use_ontology_signals is False and cfg.ontology_match_bonus_weight == 0.0

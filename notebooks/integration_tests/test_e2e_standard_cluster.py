# Databricks notebook source
# MAGIC %md
# MAGIC # E2E Integration Test: Standard Cluster (DBR 17.3 LTS)
# MAGIC
# MAGIC Tests dbxmetagen end-to-end on standard runtime across all modes.

# COMMAND ----------

# MAGIC %pip install -q -r ../../requirements.txt
# COMMAND ----------
dbutils.widgets.text("include_deterministic_pi", "true", "Run Presidio deterministic PI detection")
dbutils.widgets.text("spacy_model_names", "en_core_web_md", "spaCy model (en_core_web_md or en_core_web_lg)")
_include_det_pi = dbutils.widgets.get("include_deterministic_pi").strip().lower() == "true"
if _include_det_pi:
    _spacy_model = dbutils.widgets.get("spacy_model_names").strip()
    if _spacy_model == "en_core_web_lg":
        %pip install -q spacy==3.8.7 presidio-analyzer==2.2.358 https://github.com/explosion/spacy-models/releases/download/en_core_web_lg-3.8.0/en_core_web_lg-3.8.0-py3-none-any.whl
    elif _spacy_model == "en_core_web_md":
        %pip install -q spacy==3.8.7 presidio-analyzer==2.2.358 https://github.com/explosion/spacy-models/releases/download/en_core_web_md-3.8.0/en_core_web_md-3.8.0-py3-none-any.whl
    else:
        raise ValueError(f"Invalid spaCy model: {_spacy_model}")
dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./test_utils

# COMMAND ----------

import sys

sys.path.append("../../src")  # For git-clone or DAB deployment; pip-installed package works without this

from dbxmetagen.config import MetadataConfig
from dbxmetagen.main import main
from dbxmetagen.user_utils import sanitize_user_identifier, get_current_user
from dbxmetagen.databricks_utils import get_job_context

# Setup widgets
dbutils.widgets.text("test_catalog", "dev_integration_tests", "Test Catalog")
dbutils.widgets.text("test_schema", "dbxmetagen_tests", "Test Schema")

test_catalog = dbutils.widgets.get("test_catalog")
test_schema = dbutils.widgets.get("test_schema")

# Get current user and job context for integration tests
current_user = get_current_user()
job_context = get_job_context(None, dbutils)
job_id = job_context.get("job_id") if job_context else None

# COMMAND ----------

print_test_header("E2E Standard Cluster Test")

spark = SparkSession.builder.getOrCreate()
test_utils = IntegrationTestUtils(spark, test_catalog, test_schema)

test_passed = False
error_message = None

try:
    # Setup
    print("\nSetup: Creating test environment")
    test_utils.setup_test_environment()
    # Verifiers only accept rows written after this point (not a stale earlier run).
    run_started_at = server_now(spark)

    test_table = test_utils.create_test_table(
        "test_e2e_standard_cluster", with_comment=False
    )

    # Test Mode: comment
    print("\nTest 1: mode=comment")

    config_comment = MetadataConfig(
        yaml_file_path="../../variables.yml",
        catalog_name=test_catalog,
        schema_name=test_schema,
        table_names=test_table,
        volume_name="test_volume",
        mode="comment",
        grant_permissions_after_creation="false",
        cleanup_control_table="false",
        control_table="metadata_control_e2e_standard_{0}",
        current_user=current_user,
        job_id=job_id,
    )

    main(config_comment.__dict__)
    print("  comment mode completed")

    # Enhanced validation for comment mode
    print("  Validating comment mode outputs...")
    log_df_comment = verify_metadata_log_for_mode(
        spark, test_catalog, test_schema, test_table, "comment", since=run_started_at
    )

    # Verify control table entry
    control_table_name = (
        f"metadata_control_e2e_standard_{sanitize_user_identifier(current_user)}"
    )
    verify_control_table_entry(
        spark, test_catalog, test_schema, control_table_name, test_table, since=run_started_at
    )

    # Test Mode: pi
    print("\nTest 2: mode=pi")

    config_pi = MetadataConfig(
        yaml_file_path="../../variables.yml",
        catalog_name=test_catalog,
        schema_name=test_schema,
        table_names=test_table,
        volume_name="test_volume",
        mode="pi",
        grant_permissions_after_creation="false",
        cleanup_control_table="false",
        control_table="metadata_control_e2e_standard_{0}",
        current_user=current_user,
        job_id=job_id,
    )

    main(config_pi.__dict__)
    print("  pi mode completed")

    # Enhanced validation for PI mode
    print("  Validating PI mode outputs...")
    log_df_pi = verify_metadata_log_for_mode(
        spark, test_catalog, test_schema, test_table, "pi", since=run_started_at
    )

    # Verify control table still has entry
    verify_control_table_entry(
        spark, test_catalog, test_schema, control_table_name, test_table, since=run_started_at
    )

    # Test Mode: domain
    print("\nTest 3: mode=domain")

    config_domain = MetadataConfig(
        yaml_file_path="../../variables.yml",
        catalog_name=test_catalog,
        schema_name=test_schema,
        table_names=test_table,
        volume_name="test_volume",
        mode="domain",
        grant_permissions_after_creation="false",
        cleanup_control_table="false",
        control_table="metadata_control_e2e_standard_{0}",
        current_user=current_user,
        job_id=job_id,
    )

    main(config_domain.__dict__)
    print("  domain mode completed")

    # Enhanced validation for domain mode
    print("  Validating domain mode outputs...")
    log_df_domain = verify_metadata_log_for_mode(
        spark, test_catalog, test_schema, test_table, "domain", since=run_started_at
    )

    # Verify control table still has entry
    verify_control_table_entry(
        spark, test_catalog, test_schema, control_table_name, test_table, since=run_started_at
    )

    # Verify SQL file content (not just existence)
    print("\nValidating SQL file content...")
    user_sanitized = sanitize_user_identifier(current_user)
    sql_content = verify_sql_file_content(
        spark, test_catalog, test_schema, "test_volume", user_sanitized, test_table
    )

    # Verify mode differentiation - all three modes should have produced different outputs
    print("\nValidating mode differentiation...")
    verify_mode_differentiation(spark, test_catalog, test_schema, test_table, since=run_started_at)

    test_passed = True
    print_test_result("E2E Standard Cluster", True)

except TestFailure as e:
    error_message = str(e)
    print(error_message)
    print_test_result("E2E Standard Cluster", False, error_message)

except Exception as e:
    error_message = f"Unexpected error: {str(e)}"
    print(error_message)
    import traceback

    traceback.print_exc()
    print_test_result("E2E Standard Cluster", False, error_message)

finally:
    # Cleanup
    print("\nCleanup")
    test_utils.cleanup_test_artifacts()

    # Clean up control table
    try:
        control_table = f"{test_catalog}.{test_schema}.metadata_control_e2e_standard_{sanitize_user_identifier(current_user)}"
        spark.sql(f"DROP TABLE IF EXISTS {control_table}")
        print(f"  Dropped control table: {control_table}")
    except Exception as e:
        print(f"  Note: Could not drop control table: {e}")

# COMMAND ----------

# Return result
if not test_passed:
    raise Exception(f"Test failed: {error_message}")

dbutils.notebook.exit(json.dumps({"passed": test_passed, "error": error_message}))

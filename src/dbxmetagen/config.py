"""Configuration class for dbxmetagen."""

import logging
import uuid
from datetime import datetime
from pathlib import Path

import yaml
from dbxmetagen.user_utils import sanitize_user_identifier, get_current_user

_logger = logging.getLogger(__name__)

DEFAULT_CLASSIFICATION_MODEL = "databricks-claude-sonnet-5-5"


def _parse_bool(value):
    """Convert string/bool to actual boolean with proper validation.

    Args:
        value: Value to convert (str, bool, int, or None)

    Returns:
        bool: Parsed boolean value

    Raises:
        TypeError: If value is not str, bool, int, or None
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        # Strip whitespace to handle " true ", "false  ", etc.
        return value.strip().lower() in ("true", "1", "yes")
    if value is None:
        return False
    if isinstance(value, int):
        return bool(value)

    # Raise informative error for unexpected types
    raise TypeError(
        f"Cannot convert {type(value).__name__} to bool. "
        f"Expected str, bool, int, or None. Got: {value!r}"
    )


class MetadataConfig:
    """Configuration class for dbxmetagen."""

    ACRO_CONTENT = {}
    SETUP_PARAMS = {
        "yaml_file_path": "../variables.yml",
        "yaml_variable_names": [
            "env",
            "host",
            "catalog_name",
            "schema_name",
            "catalog_tokenizable",
            "disable_medical_information_value",
            "format_catalog",
            "model",
            "mode",
            "registered_model_name",
            "model_type",
            "volume_name",
            "table_names_source",
            "source_file_path",
            "control_table",
            "apply_ddl",
            "apply_tags",
            "certified_apply_policy",
            "skip_certified_assets",
            "enable_governed_tags",
            "governed_domain_tag_name",
            "governed_domain_separator",
            "governed_tag_max_len",
            "ddl_output_format",
            "allow_data",
            "dry_run",
            "pi_classification_rules",
            "allow_manual_override",
            "override_csv_path",
            "tag_none_fields",
            "max_prompt_length",
            "columns_per_call",
            "sample_size",
            "max_tokens",
            "word_limit_per_cell",
            "limit_prompt_based_on_cell_len",
            "temperature",
            "add_metadata",
            "acro_content",
            "allow_data_in_comments",
            "include_datatype_from_metadata",
            "include_possible_data_fields_in_metadata",
            "review_input_file_type",
            "review_output_file_type",
            "review_apply_ddl",
            "include_deterministic_pi",
            "reviewable_output_format",
            "spacy_model_names",
            "include_existing_table_comment",
            "column_with_reviewed_ddl",
            "current_user",
            "use_protected_classification_for_table",
            "domain_config_path",
            "domain_column_blacklist",
            "include_lineage",
            "grant_permissions_after_creation",
            "permission_groups",
            "permission_users",
            "run_id",
            "solo_medical_identifier",
            "include_previously_failed_tables",
            "claim_timeout_minutes",
            "cleanup_failed_tables",
            "node_type",
            "federation_mode",
            "generate_profiling_data",
            "embedding_model",
            "ontology_config_path",
            "ontology_bundle",
            "similarity_threshold",
            "profiling_max_tables",
            "incremental",
            "freshness_threshold_days",
            "warehouse_id",
            "use_kb_comments",
            "include_profiling_context",
            "include_constraint_context",
            "use_customer_context",
            "context_catalog_name",
            "context_schema_name",
            "customer_context_retrieval",
            "customer_context_top_k",
            "max_ai_candidates",
            "rule_score_min_for_ai",
            "max_candidates_per_table_pair",
            "fk_system_column_exclude_patterns",
            "fk_generic_column_names",
            "enable_data_overlap_candidates",
            "fk_data_overlap_min_containment",
            "fk_data_overlap_min_containment_ontology",
            "fk_data_overlap_min_containment_distinctive",
            "fk_data_overlap_min_distinct",
            "fk_data_overlap_weight",
            "fk_data_overlap_max_candidates",
            "fk_mirror_uniqueness_threshold",
            "ontology_vs_index",
            "use_ann_similarity",
            "ann_k_multiplier",
            "embedding_dimension",
            "ann_batch_size",
            "ann_max_workers",
            "ann_max_nodes",
            "comment_style",
        ],
        "yaml_advanced_file_path": "../variables.advanced.yml",
        "yaml_advanced_variable_names": [
            "enable_benchmarking",
            "benchmark_table_name",
            "pi_classification_tag_name",
            "pi_subclassification_tag_name",
            "domain_tag_name",
            "subdomain_tag_name",
            "chat_completion_type",
            "custom_endpoint_url",
            "custom_endpoint_secret_scope",
            "custom_endpoint_secret_key",
            "build_knowledge_graph",
            "presidio_score_threshold",
            "pi_scan_sample_size",
        ],
    }
    MODEL_PARAMS = {}

    def __init__(self, **kwargs):
        self.setup_params = self.__class__.SETUP_PARAMS
        self.model_params = self.__class__.MODEL_PARAMS
        self.log_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

        # Runtime-determined attributes with defaults
        self.job_id = None  # From job context
        self.run_id = None  # From job run context ({{job.run_id}}), fallback to UUID
        self.task_id = None  # From task context, for table claiming
        self.base_url = None  # From workspace config or 'host' YAML param
        self.notebook_path = None  # From dbutils
        self.env = None  # From widgets or bundle

        # Check if YAML loading should be skipped (for unit tests)
        skip_yaml = kwargs.pop("skip_yaml_loading", False)

        for key, value in self.setup_params.items():
            setattr(self, key, value)

        for key, value in self.model_params.items():
            setattr(self, key, value)

        # Extract yaml_file_path from kwargs BEFORE loading (if provided)
        # This allows integration tests to override the YAML file path
        if "yaml_file_path" in kwargs:
            self.yaml_file_path = kwargs["yaml_file_path"]

        # Load YAML first as defaults (unless skipped for tests)
        if not skip_yaml:
            yaml_variables = self.load_yaml()
            for key, value in yaml_variables.items():
                setattr(self, key, value)

            # Load advanced YAML variables
            yaml_advanced_variables = self.load_yaml(
                file_path=self.yaml_advanced_file_path,
                variable_names=self.yaml_advanced_variable_names,
            )
            for key, value in yaml_advanced_variables.items():
                setattr(self, key, value)

        # Then override with any passed parameters
        for key, value in kwargs.items():
            setattr(self, key, value)

        if not skip_yaml:
            self._backfill_missing_yaml_defaults()
            self._backfill_missing_advanced_yaml_defaults()

        # self.instantiate_environments()
        # Parse boolean fields properly (string "false" should be False, not True)
        self.allow_data = _parse_bool(getattr(self, "allow_data", True))
        self.apply_ddl = _parse_bool(getattr(self, "apply_ddl", False))
        self.apply_tags = _parse_bool(getattr(self, "apply_tags", getattr(self, "apply_ddl", False)))
        # Certified-asset apply policy (shared with the app). block|warn|allow; default warn.
        # skip_certified_assets is the per-run opt-in to skip (only meaningful under warn).
        from dbxmetagen.certification import normalize_policy as _norm_cert_policy
        self.certified_apply_policy = _norm_cert_policy(
            getattr(self, "certified_apply_policy", "warn")
        )
        self.skip_certified_assets = _parse_bool(
            getattr(self, "skip_certified_assets", False)
        )
        # Governed UC-Domains tag publishing (UCG-3/4). Opt-in, default-off; the key is blank
        # until verified in a Domains-enabled workspace. The ungoverned two-key domain path is
        # unaffected. See governed_tags.py.
        self.enable_governed_tags = _parse_bool(
            getattr(self, "enable_governed_tags", False)
        )
        from dbxmetagen.governed_tags import normalize_tag_key as _norm_tag_key
        self.governed_domain_tag_name = _norm_tag_key(
            getattr(self, "governed_domain_tag_name", "")
        )
        self.governed_domain_separator = str(
            getattr(self, "governed_domain_separator", "/") or "/"
        )
        try:
            self.governed_tag_max_len = int(getattr(self, "governed_tag_max_len", 256))
        except (TypeError, ValueError):
            self.governed_tag_max_len = 256
        self.dry_run = _parse_bool(getattr(self, "dry_run", False))
        self.cleanup_control_table = _parse_bool(
            getattr(self, "cleanup_control_table", False)
        )
        self.grant_permissions_after_creation = _parse_bool(
            getattr(self, "grant_permissions_after_creation", True)
        )
        self.enable_benchmarking = _parse_bool(
            getattr(self, "enable_benchmarking", False)
        )
        self.use_kb_comments = _parse_bool(getattr(self, "use_kb_comments", False))
        # Coerce here so a string "false" from a job/widget is honored. Without this the raw
        # string survived and `if self.include_existing_table_comment:` was always truthy --
        # i.e. an unchecked "Include existing table comment" had no effect (field escalation).
        # Default True matches variables.yml, so an unset value keeps historical behavior.
        self.include_existing_table_comment = _parse_bool(
            getattr(self, "include_existing_table_comment", True)
        )
        self.allow_manual_override = _parse_bool(
            getattr(self, "allow_manual_override", True)
        )
        self.use_ontology_context = _parse_bool(
            getattr(self, "use_ontology_context", False)
        )
        self.use_customer_context = _parse_bool(
            getattr(self, "use_customer_context", False)
        )
        # Where app-managed shared inputs live (customer_context + its VS index,
        # customer_acronyms, app-managed column descriptions, app-saved bundles). Default:
        # the output schema, so CLI behavior is unchanged. The app passes its home schema so
        # a run into another output schema still sees what the user saved in the app.
        self.context_catalog_name = (
            str(getattr(self, "context_catalog_name", "") or "").strip()
            or getattr(self, "catalog_name", None)
        )
        self.context_schema_name = (
            str(getattr(self, "context_schema_name", "") or "").strip()
            or getattr(self, "schema_name", None)
        )
        # Customer-context retrieval mode: 'exact' (default, historical), 'ranked' (lexical
        # relevance within the same scope filter), or 'vector' (opt-in, scalable: per-table
        # scope-prefiltered HYBRID Vector Search against customer_context_vs_index, no in-memory
        # load of the whole table; falls back to a bounded SQL read if the index is unavailable).
        # See customer_context.resolve_customer_context / resolve_customer_context_vector.
        _cc_retr = str(getattr(self, "customer_context_retrieval", "exact") or "exact").strip().lower()
        self.customer_context_retrieval = _cc_retr if _cc_retr in ("exact", "ranked", "vector") else "exact"
        try:
            self.customer_context_top_k = int(getattr(self, "customer_context_top_k", 8))
        except (TypeError, ValueError):
            self.customer_context_top_k = 8
        self.include_lineage = _parse_bool(getattr(self, "include_lineage", True))
        self.include_deterministic_pi = _parse_bool(
            getattr(self, "include_deterministic_pi", True)
        )
        self.incremental = _parse_bool(getattr(self, "incremental", True))
        self.build_knowledge_graph = _parse_bool(
            getattr(self, "build_knowledge_graph", False)
        )
        self.exclude_infrastructure = _parse_bool(
            getattr(self, "exclude_infrastructure", True)
        )

        # Handle review_apply_ddl if present
        if hasattr(self, "review_apply_ddl"):
            self.review_apply_ddl = _parse_bool(self.review_apply_ddl)

        # Map 'host' YAML parameter to 'base_url' attribute for backward compatibility
        if hasattr(self, "host") and self.host and not self.base_url:
            self.base_url = self.host

        if not self.allow_data:
            self.allow_data_in_comments = False
            self.sample_size = 0
            self.filter_data_from_metadata = True
            self.include_possible_data_fields_in_metadata = False

        if getattr(self, "filter_data_from_metadata", False) and self.allow_data:
            _logger.warning(
                "filter_data_from_metadata is set but has no effect unless allow_data=false. "
                "To prevent data from reaching metadata, set allow_data=false instead."
            )

        self.columns_per_call = int(getattr(self, "columns_per_call", 5))
        self.sample_size = int(getattr(self, "sample_size", 5))
        self.pi_scan_sample_size = int(getattr(self, "pi_scan_sample_size", 20) or 0)
        self.allow_data_in_comments = _parse_bool(
            getattr(self, "allow_data_in_comments", True)
        )
        self.include_possible_data_fields_in_metadata = _parse_bool(
            getattr(self, "include_possible_data_fields_in_metadata", True)
        )

        # Parse retry/concurrent task options
        self.include_previously_failed_tables = _parse_bool(
            getattr(self, "include_previously_failed_tables", False)
        )
        self.cleanup_failed_tables = _parse_bool(
            getattr(self, "cleanup_failed_tables", False)
        )
        self.claim_timeout_minutes = int(getattr(self, "claim_timeout_minutes", 60))

        # Federation mode: force apply_ddl=false when reading from federated catalogs
        # apply_tags is allowed -- SET TAG ON syntax works on foreign tables (UC-native metadata)
        self.federation_mode = _parse_bool(getattr(self, "federation_mode", False))
        if self.federation_mode:
            self.apply_ddl = False
            if _parse_bool(getattr(self, "add_metadata", True)):
                print(
                    "[federation_mode] Forcing add_metadata=false — DESCRIBE EXTENDED "
                    "is not supported on federated tables."
                )
            self.add_metadata = False

        # Two-stage domain classification options
        self.two_stage_classification = _parse_bool(
            getattr(self, "two_stage_classification", True)
        )
        self.domain_prefilter_top_n = int(getattr(self, "domain_prefilter_top_n", 5))
        self.domain_confidence_threshold = float(
            getattr(self, "domain_confidence_threshold", 0.5)
        )

        # Warn when both standalone domain config and ontology bundle are set
        _dcp = getattr(self, "domain_config_path", None)
        _ob = getattr(self, "ontology_bundle", None)
        from dbxmetagen.ontology_resolve import is_ontology_disabled
        if _dcp and _ob and not is_ontology_disabled(_ob):
            print(
                f"[config] Both domain_config_path='{_dcp}' and ontology_bundle='{_ob}' are set. "
                f"Domain prediction will use the standalone file; ontology will use the bundle. "
                f"Ensure domain keys match domain_entity_affinity keys in the bundle."
            )

        # Comment style preset
        _VALID_COMMENT_STYLES = {"concise", "standard", "detailed"}
        self.comment_style = getattr(self, "comment_style", "standard")
        if self.comment_style not in _VALID_COMMENT_STYLES:
            raise ValueError(
                f"comment_style must be one of {_VALID_COMMENT_STYLES}, got '{self.comment_style}'"
            )

        # registered_model_name was never implemented: the code path that used it called a
        # function that did not exist, so any non-default value crashed mid-run. Fail at
        # config time instead and point at the setting that does work.
        _rmn = str(getattr(self, "registered_model_name", "default") or "").strip()
        if _rmn.lower() not in ("", "default", "none", "null"):
            raise ValueError(
                f"registered_model_name='{_rmn}' is not supported. Set 'model' to the serving "
                "endpoint name instead; pay-per-token, provisioned throughput, custom and "
                "external model endpoints all work there."
            )

        # Fallback for run_id if not provided via kwargs/YAML
        if not self.run_id:
            self.run_id = str(uuid.uuid4())

    def _backfill_missing_yaml_defaults(self) -> None:
        """Fill attributes omitted by partial yaml_file_path from bundled variables.yml."""
        bundled = Path(__file__).resolve().parent / "variables.yml"
        if not bundled.is_file():
            return
        try:
            with bundled.open("r", encoding="utf-8") as file:
                data = yaml.safe_load(file)
            if not data or "variables" not in data:
                return
            block = data["variables"]
            for name in self.yaml_variable_names:
                if hasattr(self, name):
                    continue
                if name not in block or "default" not in block[name]:
                    continue
                setattr(self, name, block[name]["default"])
        except (OSError, yaml.YAMLError, KeyError, TypeError) as e:
            _logger.debug("Skipped YAML backfill: %s", e)

    def _backfill_missing_advanced_yaml_defaults(self) -> None:
        """Fill advanced attributes from bundled variables.advanced.yml when paths resolve empty."""
        bundled = Path(__file__).resolve().parent / "variables.advanced.yml"
        if not bundled.is_file():
            return
        try:
            with bundled.open("r", encoding="utf-8") as file:
                data = yaml.safe_load(file)
            if not data or "variables" not in data:
                return
            block = data["variables"]
            for name in self.yaml_advanced_variable_names:
                if hasattr(self, name):
                    continue
                if name not in block or "default" not in block[name]:
                    continue
                setattr(self, name, block[name]["default"])
        except (OSError, yaml.YAMLError, KeyError, TypeError) as e:
            _logger.debug("Skipped advanced YAML backfill: %s", e)

    def get_temp_metadata_log_table_name(self) -> str:
        """
        Generate unique temp metadata generation log table name for this job run.
        Ensures concurrent jobs don't interfere with each other's temp tables.

        Returns:
            str: Full table name in format: catalog.schema.temp_metadata_generation_log_user_timestamp
        """

        current_user = sanitize_user_identifier(get_current_user())
        table_name = f"{self.catalog_name}.{self.schema_name}.temp_metadata_generation_log_{current_user}_{self.log_timestamp}"
        return table_name

    def load_yaml(self, file_path=None, variable_names=None):
        """Load YAML file."""
        import os

        file_path = file_path or self.yaml_file_path
        variable_names = variable_names or self.yaml_variable_names

        try:
            with open(file_path, "r") as file:
                variables = yaml.safe_load(file)
            if not variables or "variables" not in variables:
                return {}
            selected_variables = {
                key: variables["variables"][key]["default"]
                for key in variable_names
                if key in variables["variables"]
            }
            return selected_variables
        except FileNotFoundError:
            # variables.advanced.yml is optional
            if "advanced" in str(file_path):
                print(f"Note: Optional config file not found: {file_path}")
                return {}
            # Fall back to bundled variables.yml inside the package (pip install use case)
            bundled = Path(__file__).resolve().parent / "variables.yml"
            if bundled.is_file():
                _logger.debug("Relative YAML not found, using bundled: %s", bundled)
                return self.load_yaml(file_path=str(bundled), variable_names=variable_names)
            raise FileNotFoundError(
                f"[ERROR] Required configuration file not found: {file_path}\n"
                f"Current working directory: {os.getcwd()}\n"
                f"Expected path: {os.path.abspath(file_path) if os.path.exists('.') else 'N/A'}\n\n"
                f"This usually means:\n"
                f"  - Running from wrong directory (should run from notebooks/ or have correct relative path)\n"
                f"  - For integration tests: Pass all required config parameters explicitly\n"
                f"  - For job runs: Ensure yaml_file_path points to deployed location"
            )

#!/bin/bash
# LEGACY deploy wrapper -- FULLY SUPPORTED (not going away). New users can call the
# canonical flow directly:
#   databricks bundle deploy -t <target> -p <profile>   # builds wheel via artifacts.build hook
#   databricks bundle run    -t <target> -p <profile> dbxmetagen_app   # deploy app source + start
#   scripts/grant_app_permissions.sh -t <target> -p <profile>          # UC + Vector Search grants
#
# This wrapper chains those three AND preserves the old {target}.env experience: if a
# {target}.env exists it is sourced and its scalar values are translated into bundle
# variable overrides (--var), so existing customers keep deploying exactly as before
# with no migration. It no longer GENERATES YAML (databricks.yml / app.yaml / the app
# resource are static committed files now). New users can instead put values in
# variable-overrides.json (see example.env + variable-overrides.example.json).
#
# Usage: ./deploy.sh [OPTIONS]
#   -t, --target TARGET    Bundle target (default: dev)
#   -p, --profile PROFILE  Databricks CLI profile (default: DEFAULT)
#       --no-app           Skip app source deploy + start (jobs + code still deploy)
#       --yes-frontend     Rebuild the React frontend (npm install && npm run build).
#                          DEFAULT is NO rebuild -- the built dist/ is committed and shipped as-is.
#       --no-frontend      No-op (kept for backward compatibility): the frontend build is already skipped by default, so this just runs the default. Never errors.
#       --no-vs            Skip Vector Search endpoint provisioning + grant
#       --no-grants        Do not run scripts/grant_app_permissions.sh (grant manually instead)
#       --strict-grants    Exit 1 if any grant fails (for CI). Default: warn, list them, exit 0
#   -h, --help             Show this help
set -e

# Bridge a pip proxy / private index to uv (uv does not read pip config), so existing
# customers behind a corporate proxy keep working as they did on the old flow. An
# explicit UV_INDEX_URL always wins; this only fills it in when unset.
if [ -z "${UV_INDEX_URL:-}" ]; then
    _pip_idx=$(pip3 config get global.index-url 2>/dev/null || true)
    [ -n "$_pip_idx" ] && export UV_INDEX_URL="$_pip_idx" && echo "Using pip index-url for uv build: $UV_INDEX_URL"
fi

# The bundle's Python section (resources/compute_mode.py) runs from .venv. --inexact adds
# the bundle group without removing a developer's existing packages.
.venv/bin/python -c "import databricks.bundles, yaml" 2>/dev/null || uv sync --only-group bundle --inexact

TARGET="dev"
PROFILE="DEFAULT"
SKIP_APP=false
SKIP_FRONTEND=true   # default: do NOT rebuild the frontend (dist/ is committed); pass --yes-frontend to force
SKIP_VS=false
SKIP_GRANTS=false
# Default: a failed grant is reported but does not fail the deploy. Catalog-level grants
# often fail for deployers without MANAGE on the catalog, and the app may not need them.
STRICT_GRANTS=false
DEPLOY_VARS=()   # bundle-variable overrides forwarded from a legacy {target}.env, if present

while [[ $# -gt 0 ]]; do
    case $1 in
        -t|--target)   TARGET="$2"; shift 2 ;;
        -p|--profile)  PROFILE="$2"; shift 2 ;;
        --no-app)      SKIP_APP=true; shift ;;
        --yes-frontend) SKIP_FRONTEND=false; shift ;;
        --no-frontend) SKIP_FRONTEND=true; shift ;;   # backward-compat no-op: SKIP_FRONTEND already defaults to true
        --no-vs)       SKIP_VS=true; shift ;;
        --no-grants)   SKIP_GRANTS=true; shift ;;
        --strict-grants) STRICT_GRANTS=true; shift ;;
        --allow-grant-failures) STRICT_GRANTS=false; shift ;;   # backward-compat: this is now the default
        --permissions) echo "Note: --permissions is no longer needed; grants run automatically below."; shift ;;
        -h|--help)     sed -n '15,25p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *)             echo "Unknown option: $1 (use --help)"; exit 1 ;;
    esac
done

echo "=================================================================="
echo " deploy.sh (legacy wrapper -- fully supported). It chains:"
echo "   scripts/grant_app_permissions.sh -t $TARGET -p $PROFILE   (pre-deploy, only if run_as is an SP)"
echo "   databricks bundle deploy -t $TARGET -p $PROFILE"
echo "   databricks bundle run    -t $TARGET -p $PROFILE dbxmetagen_app"
echo "   scripts/grant_app_permissions.sh -t $TARGET -p $PROFILE"
echo " and translates a ${TARGET}.env (if present) into bundle vars."
echo "=================================================================="

# Legacy {target}.env support (fully supported). If present, source it and forward its
# scalar values as bundle-variable overrides so existing customers deploy exactly as
# before -- no migration needed. Sourcing also EXPORTS the values, so
# grant_app_permissions.sh (which honors exported catalog_name/schema_name/warehouse_id/
# app_name/vs_endpoint_name) picks them up too. New users: use variable-overrides.json.
ENV_FILE="${TARGET}.env"
if [ -f "$ENV_FILE" ]; then
    echo ""
    echo "=== Loading legacy ${ENV_FILE} (fully supported) ==="
    set -a; source "$ENV_FILE"; set +a
    # Scalar vars that map 1:1 to a declared bundle variable -> forward as --var.
    # Every key documented in example.env must be listed here (or in the changed-shape
    # list below); tests/test_deploy_env_forwarding.py enforces it.
    for _v in catalog_name schema_name warehouse_id vs_endpoint_name node_type \
              policy_id budget_policy_id enable_obo app_name app_name_suffix app_display_name model \
              default_view_mode enable_context_vector_index enable_uc_pages uc_pages_judge_model \
              max_upload_mb; do
        if [ -n "${!_v:-}" ]; then
            DEPLOY_VARS+=(--var "${_v}=${!_v}")
        fi
    done
    [ ${#DEPLOY_VARS[@]} -gt 0 ] && echo "  Forwarded ${#DEPLOY_VARS[@]} override(s) from ${ENV_FILE}."
    # Knobs whose SHAPE changed -- can't be a simple --var; must move to
    # variable-overrides.json (see variable-overrides.advanced.example.json).
    # (policy_id is a plain scalar again and IS forwarded above -- see the
    # Databricks CLI >= 1.10.0 note below.)
    for _old in spn_id permission_groups permission_users; do
        if [ -n "${!_old:-}" ]; then
            echo "  NOTE: '${_old}' changed shape and was NOT forwarded -- migrate it to variable-overrides.json:"
            case "$_old" in
                spn_id)     echo "        run_as: {\"service_principal_name\": \"...\"}." ;;
                permission_groups|permission_users) echo "        app_permissions: [{group_name|user_name, level: CAN_USE}]." ;;
            esac
        fi
    done
    # user_api_scopes is declared by default now (app_variables.yml), so enabling OBO
    # needs no scope handling here -- enable_obo just flips the runtime principal.
    echo ""
fi

if ! command -v databricks &> /dev/null; then
    echo "Error: Databricks CLI not found. Install: https://docs.databricks.com/dev-tools/cli/install.html" >&2
    exit 1
fi

# --- Databricks CLI version pre-flight (>= 1.10.0) ---
# The bundle wires policy_id into the job clusters as a plain variable (empty by
# default). CLI >= 1.10.0 DROPS an empty policy_id before deploy; older CLIs send
# it as "" and the Jobs API rejects it with "'' is not a valid cluster policy ID"
# -- so EVERY deploy (policy or not) needs >= 1.10.0. databricks.yml also declares
# this via databricks_cli_version, which hard-stops the deploy; this note just
# fails earlier with a clearer message and an upgrade pointer.
# Anchor on the CLI's own "v<major>.<minor>.<patch>" token (e.g. "Databricks CLI
# v1.12.1") so a stray go-toolchain version in the output can't be grabbed instead.
# Fall back to a bare X.Y.Z match if a future build drops the "v" prefix.
_cli_ver=$(databricks version 2>/dev/null | grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+' | head -1 | tr -d 'v')
[ -z "$_cli_ver" ] && _cli_ver=$(databricks version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1)
if [ -n "$_cli_ver" ]; then
    _cli_major=${_cli_ver%%.*}; _cli_minor=${_cli_ver#*.}; _cli_minor=${_cli_minor%%.*}
    if [ "$_cli_major" -lt 1 ] || { [ "$_cli_major" -eq 1 ] && [ "$_cli_minor" -lt 10 ]; }; then
        echo "" >&2
        echo "Error: Databricks CLI ${_cli_ver} is too old -- this bundle requires >= 1.10.0." >&2
        echo "       CLI < 1.10.0 sends an empty policy_id as \"\" and the Jobs API rejects it." >&2
        echo "       Upgrade: https://docs.databricks.com/dev-tools/cli/install.html" >&2
        echo "" >&2
        exit 1
    fi
else
    # Couldn't parse `databricks version` -- don't hard-fail (parsing is best-effort),
    # but warn so a subsequent version-related deploy error is not a mystery. The
    # databricks_cli_version constraint in databricks.yml still enforces >= 1.10.0.
    echo "Note: could not determine the Databricks CLI version to pre-check it." >&2
    echo "      This bundle requires CLI >= 1.10.0 (see databricks.yml)." >&2
fi

REPO_ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$REPO_ROOT"

# --- Frontend build (opt-in). dist/ is committed and shipped as-is, so a rebuild is only
#     needed when the app source changed and you want it reflected in this deploy. Default
#     skips it; pass --yes-frontend to force. ---
if [ "$SKIP_FRONTEND" = false ] && [ "$SKIP_APP" = false ] && [ -f apps/dbxmetagen-app/app/src/package.json ]; then
    if command -v npm &> /dev/null; then
        echo ""
        echo "=== Rebuilding frontend (--yes-frontend) ==="
        (cd apps/dbxmetagen-app/app/src && npm install && npm run build)
    else
        echo "Note: --yes-frontend given but npm not found -- shipping the committed dist/ as-is."
    fi
elif [ "$SKIP_APP" = false ]; then
    echo "Skipping frontend rebuild (default) -- shipping the committed dist/. Pass --yes-frontend to rebuild."
fi

# --- Pre-flight: warn (do NOT fail) if no catalog_name source is visible, so a
#     customer doesn't end up with a deployed-but-mis-configured app that only
#     shows "CATALOG_NAME not set". Checks every place a value could come from. ---
_have_catalog=false
[ -n "${catalog_name:-}" ] && _have_catalog=true                       # exported (shell or sourced {target}.env)
[ -n "${BUNDLE_VAR_catalog_name:-}" ] && _have_catalog=true            # BUNDLE_VAR_* env
[ -f ".databricks/bundle/${TARGET}/variable-overrides.json" ] && _have_catalog=true
printf '%s\n' "${DEPLOY_VARS[@]}" | grep -q '^catalog_name=' && _have_catalog=true   # forwarded from {target}.env
if [ "$_have_catalog" = false ]; then
    echo ""
    echo "WARNING: no catalog_name found for target '${TARGET}'. Checked: \$catalog_name,"
    echo "         \$BUNDLE_VAR_catalog_name, .databricks/bundle/${TARGET}/variable-overrides.json,"
    echo "         and ${TARGET}.env. The deploy will still succeed, but the app will show"
    echo "         'CATALOG_NAME not set' until you configure it. Set it via any of:"
    echo "           mkdir -p .databricks/bundle/${TARGET} && \\"
    echo "             cp variable-overrides.example.json .databricks/bundle/${TARGET}/variable-overrides.json  # then edit"
    echo "           - or create ${TARGET}.env with 'catalog_name=...' (legacy)"
    echo "           - or export BUNDLE_VAR_catalog_name=..."
    echo ""
fi

# --- Deploy (wheel builds via the artifacts.build hook) ---
# The app_lifecycle variable defaults to {} (no `started` field), which is safe on
# BOTH deploy engines -- so this build never trips the terraform engine's
# "lifecycle.started is only supported in direct deployment mode" error, regardless of
# whether this bundle's state is on terraform (legacy) or direct. The `bundle run`
# step below deploys the app source AND starts it, so the started lifecycle is not
# needed here. (A complex var cannot be set via --var/BUNDLE_VAR_*; the one-step
# started:true is opt-in via variable-overrides.json on the direct engine only.)
GRANT_ARGS=(-t "$TARGET" -p "$PROFILE")
[ "$SKIP_VS" = true ] && GRANT_ARGS+=(--no-vs)

# --- Pre-deploy grants, only when jobs run_as is a service principal ---
# The Jobs API refuses to create a job whose run_as SP the deployer lacks the
# "Service Principal: User" role on, so grant_app_permissions.sh must set that up
# BEFORE the deploy (it also grants the jobs SP; the app SP is handled post-deploy).
# Resolve the bundle once for the identity checks (scripts/bundle_identity_check.py):
# the jobs-SP to grant before deploying, plus warnings for settings that silently
# misbehave (an ignored run_as override, an alert_email that is not an email
# address, an SP deploy nobody else can open). Warnings never stop the deploy.
_bundle_json=$(databricks bundle validate -t "$TARGET" -p "$PROFILE" "${DEPLOY_VARS[@]}" --output json 2>/dev/null || echo "")
_run_as_line=$(printf '%s' "$_bundle_json" | python3 scripts/bundle_identity_check.py 2>/dev/null || echo "")
_deploy_warnings=$(printf '%s' "$_bundle_json" | python3 scripts/bundle_identity_check.py --warnings --target "$TARGET" 2>/dev/null || echo "")
IFS=$'\t' read -r _run_as_id _run_as_kind _run_as_state <<< "$_run_as_line"
_run_as_sp=""
if [ "$_run_as_kind" = "service_principal_name" ] && [ "$_run_as_state" != "ignored" ]; then
    _run_as_sp="$_run_as_id"
fi
if [ -n "$_deploy_warnings" ]; then
    echo "" >&2
    echo "$_deploy_warnings" >&2
fi
if [ -n "$_run_as_sp" ] && [ "$SKIP_GRANTS" = false ]; then
    echo ""
    echo "=== grant_app_permissions.sh (pre-deploy: jobs run_as SP ${_run_as_sp}) ==="
    # Setup pass only (the app may not exist yet); the post-deploy pass reports failures.
    scripts/grant_app_permissions.sh "${GRANT_ARGS[@]}" --allow-failures
fi

echo ""
echo "=== bundle deploy (target=${TARGET}, profile=${PROFILE}) ==="
# Capture the exit code without set -e aborting first, so we can attach a CLI-version
# hint if the deploy failed for a version/policy_id reason (the two most common causes).
_deploy_rc=0
databricks bundle deploy -t "$TARGET" -p "$PROFILE" "${DEPLOY_VARS[@]}" || _deploy_rc=$?
if [ "$_deploy_rc" -ne 0 ]; then
    echo "" >&2
    echo "Error: 'databricks bundle deploy' failed (exit ${_deploy_rc})." >&2
    echo "  If the error above mentions the CLI version, an empty/invalid policy_id, or" >&2
    echo "  \"'' is not a valid cluster policy ID\": this bundle requires Databricks CLI >= 1.10.0" >&2
    echo "  (it drops an empty policy_id before deploy; older CLIs send \"\" and the Jobs API" >&2
    echo "  rejects it). Your CLI: ${_cli_ver:-unknown}. Upgrade: https://docs.databricks.com/dev-tools/cli/install.html" >&2
    echo "" >&2
    exit "$_deploy_rc"
fi

# --- Deploy app source + start ---
if [ "$SKIP_APP" = false ]; then
    echo ""
    echo "=== bundle run dbxmetagen_app (deploy app source + start) ==="
    databricks bundle run -t "$TARGET" -p "$PROFILE" "${DEPLOY_VARS[@]}" dbxmetagen_app
fi

# --- Post-deploy UC + Vector Search grants (idempotent) ---
_grants_rc=0
if [ "$SKIP_GRANTS" = true ]; then
    echo ""
    echo "=== Skipping grant_app_permissions.sh (--no-grants) ==="
    echo "  Grant the app SP its Unity Catalog and Vector Search access yourself:"
    echo "  scripts/grant_app_permissions.sh -t ${TARGET} -p ${PROFILE}, or docs/MANUAL_DEPLOYMENT.md."
else
    echo ""
    echo "=== grant_app_permissions.sh ==="
    _grants_flags=()
    [ "$STRICT_GRANTS" = true ] && _grants_flags+=(--strict)
    scripts/grant_app_permissions.sh "${GRANT_ARGS[@]}" "${_grants_flags[@]}" || _grants_rc=$?
fi

echo ""
echo "=== Deployment complete ==="
if [ -n "$_deploy_warnings" ]; then
    echo "" >&2
    echo "Reminder -- deploy warnings (details above):" >&2
    echo "$_deploy_warnings" | grep '^WARNING' >&2
fi
if [ "$_grants_rc" -ne 0 ]; then
    echo "" >&2
    echo "Deploy finished, but some grants failed (see above). Fix them and re-run" >&2
    echo "scripts/grant_app_permissions.sh, or pass --no-grants to skip it." >&2
    exit "$_grants_rc"   # only reached with --strict-grants; the script exits 0 otherwise
fi

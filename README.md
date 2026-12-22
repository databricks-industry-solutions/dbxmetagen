<img src="images/dbxmetagen_logo.png" alt="dbxmetagen logo" width="120" />

# dbxmetagen: AI-Native Metadata and Semantic Layer for Databricks

<img src="images/DBXMetagen_arch_hl.png" alt="High-level DBXMetagen Architecture" width="800" />

**dbxmetagen** turns raw Unity Catalog tables into governed, AI-queryable knowledge. It generates AI-reviewed metadata (descriptions, PII/PHI/PCI tags, business-domain classification), maps formalized ontologies to your schema, predicts join keys, builds a knowledge graph and retrieval layer on top, and uses that model to auto-generate a semantic layer (UC metric views) and Genie spaces, with human review at every step. The pipeline runs in four stages:

**1. Metadata generation**: the foundation

- **Comment generation**: AI-generated descriptions for tables and columns
- **PI classification**: Identify and tag PII, PHI, and PCI (LLM + rule-based spaCy/Presidio)
- **Domain classification**: Categorize tables into business domains and subdomains
- **Customer context**: Inject domain-specific knowledge into prompts, scoped by catalog/schema/table/pattern
- **Metadata review**: Human-in-the-loop review, edit, and apply workflow; the governance centerpiece
- **UC Pages (opt-in)**: Plan, write and publish governed business-concept Pages with claim-level provenance and quality scoring (see [Dashboard App](#dashboard-app))

**2. Knowledge platform**: ontology, profiling, join keys, vector indexes, and knowledge graph

- **Knowledge base**: Aggregated table/column/schema metadata with extended system properties
- **Formal ontologies + entity discovery**: Map tables/columns to standard ontologies: FHIR R4, OMOP CDM, Schema.org, Dublin Core, FIBO Foundations (financial services), with multiple bundles coexisting in one schema
- **Knowledge graph**: Entity-relationship model with embeddings, similarity, clustering, and quality scores
- **FK prediction**: AI + heuristic foreign-key discovery (distinct from join-key suggestion), with column-similarity ranking and ontology hints
- **Data profiling & quality scoring**: Automated profiling with gradient-boosted quality grades
- **Vector Search indexes**: Hybrid semantic + lexical retrieval over metadata and ontology entities

**3. Semantic layer & Genie**: a business model from your data

- **Metric view generation**: Generate UC metric views (measures, dimensions, joins, filtered measures, windows) with SQL validation, deduplication, and autofix
- **Genie space builder**: Generate Genie spaces with instructions and example SQL, and **pull curated SQL from existing Genie spaces to seed new metric views** (cover a data-mart layer without touching the room)
- **ERD recommender**: Hybrid LLM + heuristic engine that proposes metric-view structure from your table relationships

**4. Agents & serving**: explore it in natural language

- **Deep analysis & analyst agents**: GraphRAG-style natural-language exploration of the catalog and its relationships
- **Metric-view agent**: chat-driven metric discovery over deployed views
- **Web dashboard**: FastAPI + React app covering the full lifecycle (Generate · Review · Explore)

The core value is **metadata generation and a governed knowledge graph**. The dashboard drives the
full lifecycle, but every output is a standard Delta table or Vector Search index you can consume
from any tool: notebooks, dashboards, Genie spaces, agents, or your own applications.

*Just want to get it running? Jump to the [**Quickstart**](#quickstart): deploy is Step 0 through Step 3, and [your first run](#your-first-run) is right after.*

> [!NOTE]
> **dbxmetagen is a Solutions Accelerator.** Every output — comments, PII/PHI/PCI tags, domain
> classifications, ontology mappings, FK predictions, metric views, Genie spaces — is AI-generated
> and meant to be reviewed by a human before it's applied or trusted. Nothing touches your catalog
> until you review and apply it (`apply_ddl=false` by default). See [Human Review](#human-review).

## Quickstart

> [!TIP]
> **Just want to deploy?** Set three variables ([Step 1](#step-1--set-your-per-workspace-variables-paths-a--b)), then run two commands ([Step 3, Path A](#path-a--cli-recommended)). Everything after that is optional or for other environments.

### Prerequisites

You always need a **Databricks workspace with Unity Catalog enabled** and a **Foundation Model endpoint** (e.g. `databricks-claude-sonnet-5-5`). Beyond that, requirements depend on how you deploy:


| Deploy path                                                                                                      | Also needs                                                                                                                  |
| ---------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| **CLI** ([Path A](#path-a--cli-recommended)) or **`deploy.sh`** ([Path B](#path-b--deploysh-legacy-one-command)) | Databricks CLI **≥ 1.10.0**, Python 3.10+, and [uv](https://docs.astral.sh/uv/) — uv builds the wheel locally during deploy |
| **Workspace UI** ([Path C](#path-c--workspace-ui-no-local-machine))                                              | Nothing extra — the wheel is built for you in the workspace                                                                 |
| **Notebook fallback**                                                                                            | Nothing extra — deploys from Databricks notebooks via the Python SDK                                                        |


**Node.js / `npm` is never required to deploy** — the React frontend ships prebuilt and committed. Only contributors who change the frontend rebuild it.

**How the steps map to paths:** Paths **A** and **B** (CLI) follow Steps 0–3 in order. Path **C** (workspace UI) sets its variables and deploys entirely in the bundle editor — skip Steps 0–1 and go straight to [Path C](#path-c--workspace-ui-no-local-machine). Step 2 (cloud node type) applies to every path.

### Step 0 — Install & authenticate the CLI (Paths A / B only)

**Skip this if you're deploying from the workspace UI** ([Path C](#path-c--workspace-ui-no-local-machine)) — the workspace is already authenticated. For the CLI paths, install the two tools from Prerequisites and log in once:

```bash
# 1. Databricks CLI (Homebrew shown; see the install docs for other OSes) — must be >= 1.10.0
brew tap databricks/tap && brew install databricks     # https://docs.databricks.com/dev-tools/cli/install.html
databricks version                                     # confirm >= 1.10.0

# 2. Log in — this creates the profile you pass as -p <your-profile>
databricks auth login --host https://<your-workspace-host> --profile <your-profile>
databricks auth profiles                               # verify <your-profile> is listed and VALID

# 3. Install uv (builds the wheel during deploy)
curl -LsSf https://astral.sh/uv/install.sh | sh        # or `brew install uv` -- https://docs.astral.sh/uv/
```

`<your-workspace-host>` is your workspace URL without a trailing slash (e.g. `dbc-1234abcd-5678.cloud.databricks.com`, `adb-123456789.11.azuredatabricks.net`, or `1234567890.gcp.databricks.com`). If you omit `--profile`, the credentials are written to the `DEFAULT` profile and you can drop `-p` from every command below.

### Step 1 — Set your per-workspace variables (Paths A / B)

`databricks.yml` is static and committed; you supply the per-workspace values as **bundle variable overrides**. The three required ones are `catalog_name`, `schema_name`, and `warehouse_id` (`vs_endpoint_name` is optional). DAB auto-loads them from `.databricks/bundle/<target>/variable-overrides.json` — **that exact path** (a repo-root copy is *not* picked up). `.databricks/` is gitignored and doesn't exist in a fresh clone, so create it:

```bash
git clone https://github.com/databricks-industry-solutions/dbxmetagen
cd dbxmetagen
mkdir -p .databricks/bundle/dev          # match your deploy target (-t)
cp variable-overrides.example.json .databricks/bundle/dev/variable-overrides.json
# then edit that file: set catalog_name, schema_name, warehouse_id (and compute_mode if not serverless)
```

The workspace host comes from your CLI profile, not this file.

- **Where to find these values:** `catalog_name` / `schema_name` — the Unity Catalog catalog you want to document and the (new or existing) schema for the output tables; the schema is created if it doesn't exist. `warehouse_id` — **SQL Warehouses → your warehouse → Connection details** (or the last path segment of the warehouse's URL). Your **model endpoint** (the `databricks-claude-sonnet-5-5` default, or an override such as `databricks-claude-sonnet-4-6`) must exist under **Serving** as a Foundation Model or provisioned-throughput endpoint — availability is region-dependent, so confirm it before deploying.
- **Deploying from the workspace UI ([Path C](#path-c--workspace-ui-no-local-machine))?** You don't create this file by hand — the **⋮ → Configure variable overrides** editor writes the same file for you inside your Git Folder. Follow Path C instead.
- **`compute_mode`** (optional, default `serverless`): which compute-specific job set to deploy. See [Compute mode](#compute-mode-serverless-classic-or-both) below.
- **Prefer flags?** Pass `--var "catalog_name=...,schema_name=...,warehouse_id=..."` or `BUNDLE_VAR_*` env vars instead of the file.
- **Reference files:** `variable-overrides.example.json` (basic, copied above) and `variable-overrides.advanced.example.json` (adds `run_as` SP, OBO scopes, app permissions, cluster policy, Lakebase) are copy-ready. `variables.yml` / `variables.advanced.yml` / `resources/app_variables.yml` **declare** every overridable variable; `example.env` is an annotated human reference (no tool reads it, so you never edit it in place).

> If you skip this step the deploy still **succeeds** — the app just shows a clear **"CATALOG_NAME not set"** banner telling you what to fix. It never fails cryptically.

### Step 2 — Azure / GCP only: set the cluster node type

The default job-cluster `node_type` is `i3.2xlarge` (an **AWS** type). On another cloud, set `node_type` alongside your other variables before deploying — in `variable-overrides.json` for Paths A/B, or in the ⋮ **Configure variable overrides** editor for Path C:

- **Azure:** `Standard_D8s_v3`
- **GCP:** `n2-highmem-8`

The node type only matters for classic jobs, which are not deployed by default (see compute mode below).

### Compute mode: serverless, classic, or both

Metadata generation, the analytics pipeline and the Lakebase sync each come as classic jobs (7, on ML-runtime job clusters) and serverless jobs (5; the serverless metadata jobs always build the knowledge base, so they cover the classic "+KB build" variants too). The `compute_mode` variable picks which set deploys; the 14 jobs in `resources/jobs/main/` always deploy:

| `compute_mode` | Deploys | App |
|---|---|---|
| `serverless` (default) | `resources/jobs/serverless/` | runs everything on serverless; no compute toggle |
| `classic` | `resources/jobs/classic/` | runs everything on classic clusters; no compute toggle |
| `all` | both folders | shows the "Use serverless" toggle per run |

Set it like any other variable, e.g. `"compute_mode": "classic"` in `variable-overrides.json` or `--var compute_mode=all`. Serverless-only workspaces must use `serverless`. Serverless gives up little for most estates; classic adds distributed graph clustering (MLlib, no 200,000-node cap) and Excel review/DDL output, which serverless does not support.

The selection runs in [Python for DABs](https://docs.databricks.com/aws/en/dev-tools/bundles/python/) (`resources/compute_mode.py`), so the CLI needs `databricks-bundles` in the repo's `.venv`. Create it once before the first deploy:

```bash
uv sync --only-group bundle --inexact   # deploy-only; developers can run plain `uv sync`
```

### Step 3 — Deploy (pick one path)

All three paths are **equivalent, fully-supported peers**: the same bundle, the same `artifacts.build` wheel hook, the same jobs (19 with the default `compute_mode`, 21 classic, 26 all) + app. Pick the one that matches your environment. Anything that applies *after* the deploy — starting the app, grants, OBO — is in [After deploy](#after-deploy) and is the same for all paths.

#### Path A — CLI (recommended)

```bash
databricks bundle deploy -t dev -p <your-profile>                # build wheel + register the jobs & the app
databricks bundle run    -t dev -p <your-profile> dbxmetagen_app # deploy app source + start the app
```

That's the whole happy path. `bundle deploy` registers the app and syncs its files but does **not** start it — the `bundle run` line does. Best for CI, since each step is visible.

> **Cold first deploy:** if the app shows "not deployed yet," run `bundle deploy` again (or re-run the `bundle run` line). This can happen on a brand-new app or right after `bundle destroy`.

#### Path B — `deploy.sh` (legacy, one command)

A **legacy but fully-supported** wrapper that chains Path A's two commands into one:

```bash
./deploy.sh -t dev -p <your-profile>
```

It generates no YAML (`databricks.yml`, `app.yaml`, and the app resource are static committed files). It adds two conveniences for older setups:

- **`{target}.env` support** — if a `dev.env` / `demo.env` / `prod.env` exists, its scalar values (`catalog_name`, `schema_name`, `warehouse_id`, `vs_endpoint_name`, `node_type`, `budget_policy_id`, `enable_obo`, `app_name`, `app_name_suffix`, `app_display_name`, `model`) are forwarded as `--var` overrides, so a legacy `.env`-based deploy keeps working with no migration. (Knobs whose *shape* changed — `policy_id`, `spn_id`, `permission_groups/users` — are **not** forwarded; the script prints how to move them to `variable-overrides.json`.) A `variable-overrides.json` works here too.
- **pip → uv proxy bridge** — if `pip` has a private index (`global.index-url`) and `UV_INDEX_URL` is unset, it forwards that index to `uv` for the wheel build (corporate-proxy environments).

Flags: `-t/--target`, `-p/--profile`, `--yes-frontend` (rebuild the React frontend — **off by default**, since the committed `dist/` ships as-is; pass only when the app source changed), `--no-frontend` (a **no-op** kept for backward compatibility — the build is already skipped by default, so it never errors), `--no-vs` (skip the Vector Search endpoint + grant).

#### Path C — Workspace UI (no local machine)

The bundle editor's **Deploy** button is a first-class peer to the CLI — same engine, same wheel hook (the wheel is built for you in the workspace). See also [`docs/MANUAL_DEPLOYMENT.md`](docs/MANUAL_DEPLOYMENT.md).

1. Clone the repo as a **Git Folder** (**Workspace → your folder → Create → Git folder**, URL `https://github.com/databricks-industry-solutions/dbxmetagen`) and check out the branch you want.
2. Open **`databricks.yml`** in the editor. In the **Bundle** panel on the right, select your **target** (e.g. `dev`).
3. Click the **⋮** (three-dots) menu next to **Deploy** → **Configure variable overrides**, fill in `catalog_name`, `schema_name`, and `warehouse_id` (as JSON), then **Save**. This writes the same `.databricks/bundle/<target>/variable-overrides.json` the CLI reads, inside your Git Folder (gitignored, not committed). **For a one-step deploy, also add** `"app_lifecycle": {"started": true}` here — the UI always uses the direct engine, so this makes step 4 deploy the app source and start it in one click (see [After deploy](#after-deploy)).
4. Click **Deploy** (top of the bundle editor). This builds the wheel and registers all jobs + the app. If you set `app_lifecycle` in step 3, it also **deploys the app source and starts it in the same step** (wait a few minutes while it installs the wheel). Otherwise it only registers/syncs the app — start it in step 5.
5. **Start the app** (only if you did *not* set `app_lifecycle`, or the app shows **"App has not been deployed yet"** — which can also happen on a cold first deploy even with `started:true`): click the **run icon (▶)** on the `dbxmetagen_app` resource in the **Bundle resources** pane (the UI equivalent of `bundle run dbxmetagen_app`), **or** click **Deploy** again.

> **Do NOT use the app's own "Deploy" button on the Apps page.** That path reads `app.yaml` (which intentionally carries no env) and brings the app up **without** its configuration — this is the usual cause of the "CATALOG_NAME not set" banner. Only the **bundle-editor Deploy** (step 4) or the CLI `bundle run` applies the app's environment.

#### Fallback — Notebook deployment pipeline

If you can run **neither** the CLI nor the UI, deploy the app + **core jobs (8 of 25)** from Databricks notebooks via the Python SDK. Some dashboard features are unavailable. See [`notebook_deployment_pipeline/README.md`](notebook_deployment_pipeline/README.md). (This is different from the library-only [Partial Install](#partial-install-notebook-only) below.)

### Your first run

Open the app at **Workspace > Apps > dbxmetagen-app**. **Success looks like** the app loading its home page (not the "CATALOG_NAME not set" banner) with your catalog visible. Then generate and review metadata for one schema:

1. **Generate Metadata** → pick a schema in your catalog, leave the mode on **comment**, and click run. A small schema (~10 small tables) finishes in a few minutes. This sends table/column names and sample rows to your model endpoint.
2. Watch the job to completion (the app links to the run).
3. **Review & Apply** → read the generated descriptions, edit anything off, and **apply** the ones you approve. Nothing reaches Unity Catalog until you apply it (`apply_ddl=false` by default).
4. **Coverage** → confirm the schema now shows metadata coverage.

> **Start small, then scale up.** Begin with a very small set of tables (5–10), evaluate the cost, performance, and quality of the results, and scale up iteratively. This matters most for the analytics pipeline and semantic layer on a large knowledge base, where running against every table can be slow and costly.

That's the core loop. From here, run **PI** and **domain** modes and the analytics pipeline (knowledge graph, ontology, metric views, Genie) — see the [Jobs](#jobs) and [Human Review](#human-review) sections, and [`docs/metadata_governance_workflow.md`](docs/metadata_governance_workflow.md) for the full review-and-publish model.

### After deploy

The items below apply to **all paths** and are each **optional**:

- **One-step deploy (`app_lifecycle`).** By default (`{}`) `bundle deploy` registers the app but doesn't start it — safe on **both** deploy engines. To make a single `bundle deploy` also push the app source and start it, set `app_lifecycle` to `{"started": true}` in your overrides. **This works only on the direct engine** (workspace UI and fresh CLI). A bundle whose state came from an older `deploy.sh`/CLI run stays on the **terraform** engine (the CLI does not auto-migrate), which rejects `started` at build time — leave it `{}` there. That's why `{}` is the default: it keeps every existing deploy working unchanged.
- **Grants (only if needed).** `scripts/grant_app_permissions.sh -t dev -p <your-profile>` grants the app service principal UC access and provisions a Vector Search endpoint — things DAB can't do natively. **Skip it** if you're not using OBO and the app SP already has catalog access. In the UI, run it from a workspace **web terminal**, or grant manually — see [`docs/MANUAL_DEPLOYMENT.md`](docs/MANUAL_DEPLOYMENT.md). It lists any grant that failed and still exits 0 (a catalog-level grant often fails for deployers without MANAGE on the catalog); pass `--strict` to exit non-zero instead, e.g. in CI. `deploy.sh` runs it for you; pass `./deploy.sh --no-grants` to skip it (and grant yourself), or `--strict-grants` to fail the deploy when a grant fails.
- **Jobs only:** run just `bundle deploy` (CLI) or the bundle **Deploy** (UI) and skip the app start + grants.
- **Multiple instances in one workspace.** The app is a **singleton by name**. To run more than one target/instance in the same workspace, set `app_name_suffix` (e.g. `-dev`) in your overrides — it's appended to both the app name and the job-name prefix, so instances don't overwrite each other.
- **On-Behalf-Of (OBO) user auth** — off by default; skip if `enable_obo=false`:
  - After enabling or re-scoping OBO, **re-consent in the browser** — a stale cached consent shows up as auth/scope errors. Open the app in an **incognito window** (or sign out/in) to force a fresh consent.
  - Scopes are declared for you (`files.files`, `serving.serving-endpoints`, `sql.statement-execution`, `dashboards.genie`), so no scope wrangling is needed. Declaring scopes requires the workspace's user-token-passthrough feature; if a target lacks it, override `user_api_scopes` to `[]` to opt out.
- **Advanced overrides** (cluster policy, serverless budget, `run_as` SP, app permissions, OBO scopes, Lakebase): copy `variable-overrides.advanced.example.json` into `.databricks/bundle/<target>/variable-overrides.json` (CLI) or paste the same keys into the UI's ⋮ **Configure variable overrides** editor.
- **Recommended: attach a budget policy.** dbxmetagen's jobs run LLM calls and analytics at whatever scale you point them at, so cost can grow quickly on a large catalog. Set `budget_policy_id` (serverless) and/or `policy_id` (classic job clusters) via the overrides above so every run carries cost-attribution tags and stays within your governance/cost guardrails. Pair this with the "start small, then scale up" guidance so you can measure cost before scaling.

### Deploying to production as a service principal (CI/CD)

For production and CI/CD, deploy the `prod` target **as a service principal (SP)**. Jobs omit `run_as`, so they automatically run as the identity that deploys -- the SP -- with no `run_as` configuration. (`dev` and `demo` are development-mode targets; deploy those as a user.)

**1. Prepare the service principal.** Create it (Settings > Identity and access > Service principals) and generate an OAuth secret for it. The SP needs:
- On the output catalog/schema: `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE`, `CREATE VOLUME`, `CREATE FUNCTION`, `CREATE MATERIALIZED VIEW`, `SELECT`, `MODIFY` -- automatic if the SP owns the schema (for example, it created it). To run the grants script it must also be able to grant on that catalog and schema (owner or `MANAGE`).
- `SELECT` on the source tables you document (plus `MODIFY` and `APPLY TAG` to apply DDL), access to the model endpoint, and `CAN_USE` on the SQL warehouse (the grants script runs its `GRANT`s there).

See [docs/PERMISSIONS.md](docs/PERMISSIONS.md) for the full list and for moving an existing user-owned deployment to an SP.

**2. Authenticate the CLI as the SP** (OAuth machine-to-machine). In CI, set environment variables:

```bash
export DATABRICKS_HOST=https://<your-workspace-host>
export DATABRICKS_CLIENT_ID=<sp-application-id>
export DATABRICKS_CLIENT_SECRET=<sp-oauth-secret>   # from your CI secret store
```

or add a profile to `~/.databrickscfg` with `host`, `client_id`, and `client_secret` and pass `-p <profile>`. The runner also needs the Databricks CLI >= 1.10.0, `uv`, and access to PyPI (or set `UV_INDEX_URL` to your mirror) to build the wheel.

**3. Set the prod overrides** in `.databricks/bundle/prod/variable-overrides.json` (in CI, write the file from your pipeline). Besides the three required values, set these two -- with an SP deploy their defaults do not work:

```json
{
  "catalog_name": "my_catalog",
  "schema_name": "metadata_results",
  "warehouse_id": "0123456789abcdef",
  "alert_email": "data-team@example.com",
  "app_permissions": [{ "group_name": "data-analysts", "level": "CAN_USE" }]
}
```

- `alert_email` receives every job's failure alert. It defaults to the deploying identity, which for an SP is its application id, so alerts would reach nobody.
- `app_permissions` controls who can open the app. The deploying identity gets `CAN_MANAGE`; with the default `[]`, an SP deploy leaves only the SP and workspace admins able to open it.

`deploy.sh` and `scripts/grant_app_permissions.sh` print a warning for each of these when it is unset. The grants script exits non-zero if any grant fails, so a CI run fails visibly; the SP needs the right to grant on the output catalog and schema for it to succeed.

**4. Deploy:**

```bash
databricks bundle deploy -t prod
databricks bundle run    -t prod dbxmetagen_app
scripts/grant_app_permissions.sh -t prod
```

The bundle lands under `/Workspace/Users/<sp-application-id>/.bundle/dbxmetagen/prod`; the SP owns the app and the jobs, the jobs run as the SP, and the app's own service principal can run them (`CAN_MANAGE_RUN`). Workspace admins can see the jobs; to let a team view them too, add an entry such as `- group_name: <your-group>` / `level: CAN_VIEW` to the `permissions:` list of the `prod` target in `databricks.yml`.

**Running jobs as a different SP than the deployer** (for example, deploying as a user but running jobs as an SP) is an advanced path: see `run_as` in `variables.yml` and [docs/PERMISSIONS.md](docs/PERMISSIONS.md).

## Partial Install (Notebook Only)

If you only need core metadata generation (comments, PI, domain) without the web dashboard, managed jobs, semantic layer, or Genie Builder, install the library directly on any Databricks cluster. No CLI, Asset Bundles, or repo clone needed.

> **Not the same as the [notebook *deployment* pipeline](notebook_deployment_pipeline/README.md).** That pipeline *deploys* the app plus core jobs from notebooks (for environments that can run neither the CLI nor the UI). This section instead just **installs the library** so you can call `main()` directly — no app, no jobs, no bundle.

### 1. Install

In a Databricks notebook cell:

```python
%pip install -qqq git+https://github.com/databricks-industry-solutions/dbxmetagen.git@main
dbutils.library.restartPython()
```

Or if you cloned the repo, install from local source:

```python
%pip install -qqq -r ../requirements.txt ..
dbutils.library.restartPython()
```

### 2. Generate metadata

```python
from dbxmetagen.main import main

main({
    "catalog_name": "my_catalog",
    "table_names": "my_catalog.my_schema.my_table",
    "mode": "comment",              # or "pi" or "domain"
    "schema_name": "metadata_results",
    "model": "databricks-claude-sonnet-5-5",
    "table_names_source": "parameter",
})
```

Use `"my_catalog.my_schema.*"` to process all tables in a schema.

#### Customer context (optional)

Inject your own business meaning into every prompt — glossary terms, column
semantics, "what this schema really is" — so generated comments and classifications
reflect domain knowledge, not just the data shape. Write a YAML file with a
top-level `contexts:` list (see `examples/customer_context.yaml`):

```yaml
# ./contexts/my_context.yaml
contexts:
  - scope: my_catalog.my_schema        # catalog | schema | table | pattern (glob)
    scope_type: schema
    context_text: >-
      Investment-ops warehouse. "Position" = a portfolio holding, not a job role.
      Amounts are USD unless a currency column says otherwise.
```

Then point `main()` at the folder — it seeds the `customer_context` table (a MERGE,
so re-runs are idempotent) before generating. **Both keys are required:**

```python
main({
    "catalog_name": "my_catalog",
    "table_names": "my_catalog.my_schema.*",
    "mode": "comment",
    "schema_name": "metadata_results",
    "table_names_source": "parameter",
    "use_customer_context": "true",
    "customer_context_yaml_dir": "./contexts",   # folder of *.yaml files
})
```

More specific scopes win (table > pattern > schema > catalog); matches are
concatenated in that order. This is the same `customer_context` table the app UI
manages, so context seeded here also shows up there.

### 3. Run analytics (optional)

After metadata generation, build the knowledge base and graph:

```python
from pyspark.sql import SparkSession
from dbxmetagen import build_knowledge_base, build_knowledge_graph, generate_embeddings, build_ontology

spark = SparkSession.builder.getOrCreate()
build_knowledge_base(spark, "my_catalog", "metadata_results")
build_knowledge_graph(spark, "my_catalog", "metadata_results")
generate_embeddings(spark, "my_catalog", "metadata_results")
build_ontology(spark, "my_catalog", "metadata_results")
```

The `examples/` notebooks show how to use dbxmetagen as a **standalone pip-installable library** -- useful for embedding into your own projects or quick ad-hoc runs. They install directly from GitHub and do not require cloning the repo or running `deploy.sh`. See the [examples README](examples/README.md) for details.


| Notebook                                 | What it does                                                        |
| ---------------------------------------- | ------------------------------------------------------------------- |
| `examples/01_generate_metadata.py`       | Run all three modes (comment, PI, domain) for richest Genie context |
| `examples/02_build_knowledge_bases.py`   | Structured KB tables from raw metadata                              |
| `examples/03_build_analytics.py`         | Graph, ontology, embeddings, profiling, FK prediction, quality      |
| `examples/04_generate_semantic_layer.py` | Metric view definitions from business questions                     |
| `examples/05_create_genie_spaces.py`     | Genie spaces with auto-splitting for large schemas                  |


## Disclaimer

> **Regulatory compliance — including HIPAA — is always the sole responsibility of the user.**
> dbxmetagen is a tool that generates and classifies metadata; it does **not** guarantee, certify,
> or ensure HIPAA (or any other regulatory) compliance. PII/PHI/PCI detection is AI-assisted and
> **not** a substitute for a compliance review. You are responsible for validating all output,
> controlling what data is sent to model endpoints, and meeting every legal and regulatory
> obligation that applies to your data and jurisdiction.

- AI-generated metadata must be human-reviewed for compliance — PII/PHI/PCI detection can produce
false negatives, and you must review all sensitivity classifications before relying on them.
- Generated comments may include data samples depending on settings (`sample_size`, `allow_data`);
set `sample_size=0` to send no row data to the model.
- Unless configured otherwise, dbxmetagen sends data to the specified model endpoint. You control
the endpoint and what data leaves your environment.
- Compliance (e.g., HIPAA, GDPR, PCI-DSS) is the user's responsibility, as stated above.

## Architecture

```mermaid
flowchart TB
    subgraph sources [Data Sources]
        SYS[System Tables]
        LOG[metadata_generation_log]
        LLM[LLM Responses]
    end

    subgraph kb [Knowledge Base Layer]
        TKB[table_knowledge_base]
        CKB[column_knowledge_base]
        SKB[schema_knowledge_base]
        EXT[extended_metadata]
    end

    subgraph profiling [Profiling Layer]
        PROF[profiling_snapshots]
        CS[column_profiling_stats]
        DQ[data_quality_scores]
    end

    subgraph graph [Graph Layer]
        GN[graph_nodes]
        GE[graph_edges]
        NCA[node_cluster_assignments]
        CM[clustering_metrics]
    end

    subgraph ontology [Ontology Layer]
        ONT_CFG[ontology_bundles]
        ENT[ontology_entities]
        OCP[ontology_column_properties]
        ORL[ontology_relationships]
        OCH[ontology_chunks]
    end

    subgraph vector [Vector Index]
        VSI[metadata_vs_index]
    end

    subgraph app [Dashboard App]
        API[FastAPI Backend]
        UI[React Frontend]
        AGT[LangGraph GraphRAG Agent]
        LB[Lakebase]
    end

    SYS --> EXT
    SYS --> PROF
    LOG --> TKB
    LOG --> CKB
    TKB --> SKB
    LLM --> LOG

    TKB --> GN
    CKB --> GN
    SKB --> GN
    EXT --> GN
    PROF --> GN
    DQ --> GN

    GN --> GE
    GE --> NCA
    NCA --> CM

    ONT_CFG --> ENT
    ONT_CFG --> OCH
    GN --> ENT
    ENT --> OCP
    ENT --> ORL

    GN --> VSI
    OCH --> VSI

    GN --> LB
    GE --> LB
    LB --> AGT
    VSI --> AGT
    API --> AGT
    API --> UI
```

### Pipeline overview

dbxmetagen has two phases:

**Phase 1 -- Core metadata generation** (`generate_metadata.py` / `main()`):

- Runs one mode at a time: `comment`, `pi`, or `domain`
- Run comment mode first (or in parallel with PI + domain via `metadata_parallel_modes_job`) -- the analytics pipeline depends on all three modes having completed
- Writes results to `metadata_generation_log`
- Can apply DDL directly or output to files for review
- Each run re-processes all tables in scope (no incremental mode for generation)

**Phase 2 -- Analytics pipeline** (run after Phase 1):

- Aggregates log data into knowledge bases (table, column, schema)
- Builds a knowledge graph with nodes and edges
- Generates embeddings, discovers ontology entities, computes similarity
- Runs profiling, quality scoring, clustering, and FK prediction
- Supports incremental mode (`incremental=true`): each task checks upstream watermarks and skips if nothing changed

### Layers


| Layer              | Tables                                                                                                             | Purpose                                                                                                                                |
| ------------------ | ------------------------------------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------- |
| **Knowledge Base** | `table_knowledge_base`, `column_knowledge_base`, `schema_knowledge_base`, `extended_metadata`                      | Aggregated metadata from LLM outputs and system tables                                                                                 |
| **Profiling**      | `profiling_snapshots`, `column_profiling_stats`, `data_quality_scores`                                             | Statistical profiling and quality scoring                                                                                              |
| **Graph**          | `graph_nodes`, `graph_edges`, `node_cluster_assignments`, `clustering_metrics`, `community_summaries`              | Graph analytics with embeddings, similarity edges, K-means clustering, and AI-generated community summaries                            |
| **Ontology**       | `ontology_entities`, `ontology_column_properties`, `ontology_relationships`, `ontology_chunks`, `ontology_metrics` | Business entity discovery, column classification, relationship detection, and vector retrieval                                         |
| **Vector Index**   | `metadata_vs_index`, `ontology_vs_index`                                                                           | Hybrid semantic search over metadata documents and ontology entities. See [docs/CONFIGURATION.md](docs/CONFIGURATION.md#vector-search) |


All output tables are standard Delta tables in your output schema (`{catalog}.{schema_name}`), queryable via SQL, notebooks, or any tool that reads from Unity Catalog.

The ontology and graph system is inspired by semantic web standards (RDF, OWL, SHACL) but stores everything in Delta tables queryable via SQL. Industry bundles align with domain standards (FHIR, OMOP, Schema.org). See [docs/formal_semantics.md](docs/formal_semantics.md) for a detailed comparison.

### Running without an ontology

Set `ontology_bundle` to `none` (or `off`) when no ontology fits your estate. In the app, pick **None (no ontology)**. With the ontology off:

- The ontology tasks in the analytics pipeline (`build_ontology_vector_index`, `build_ontology`, `validate_ontology`, `refresh_ontology_edges`) exit early and report `skipped: ontology disabled`. The rest of the pipeline runs as usual.
- FK prediction ignores every ontology-derived signal, including ontology rows left by an earlier run. Name, embedding and value-overlap evidence still apply.
- Domain classification uses the general taxonomy unless you set `domain_config_path`.

An empty `ontology_bundle` is different: it means the default generic ontology (`general`). With no `domain_config_path`, an empty bundle now uses the general domain taxonomy. Earlier versions fell back to the healthcare taxonomy without saying so. For healthcare domains, choose the `healthcare` bundle or set `domain_config_path`.

Switching an output schema that already has ontology output to `none` stops any *new* ontology influence right away. Old rows stay visible in ontology views until you clean them up. To remove them, run the full analytics pipeline once with `ontology_bundle=none`, `sweep_stale_entities=true`, `sweep_stale_edges=true` and `incremental=false`. That run deletes auto-discovered entities and column properties on the tables in scope (steward-locked rows are kept) and retracts ontology-derived FK predictions. Ontology edges in `graph_edges` are cleared only when `table_names` is empty (the whole output schema), because that sweep is schema-wide.

## Human Review

Every pipeline step produces AI-generated output meant to be reviewed before it's applied to Unity Catalog. By default, `apply_ddl=false` -- nothing touches your catalog until you review and apply.

Review guidance by step:

- **Comments**: spot-check 10-20% of descriptions, especially tables with domain-specific terminology
- **PI / PHI / PCI**: review ALL sensitivity classifications -- false negatives have compliance implications
- **Domain**: verify domain assignments match your business context
- **Ontology**: check entity mappings, especially those with confidence below 0.6
- **FK predictions**: approve correct predictions, reject false positives; use "Sync Knowledge Graph" after to propagate decisions
- **Metric views**: verify SQL expressions are valid and semantically correct before applying

The app's **Review & Apply** page is the primary review interface. The **Coverage** page tracks completeness across your schema.

### How FK review works

The review UI lists **every** candidate join for the tables in scope, ranked by confidence -- not only the pairs the model predicted as foreign keys (`is_fk=true`). Confidence is shown as a signal to help you decide, not as a filter. Your review decision is authoritative in **both** directions:

- **Reject** a predicted FK you don't want, and it stops flowing downstream.
- **Approve** a join the model did *not* predict as an FK (a lower-confidence or `is_fk=false` pair). Approving sets `is_fk=true` and marks the row reviewed.

Only reviewed-and-approved (or model-predicted `is_fk=true`) joins are synced into the knowledge graph, Vector Search index, metric views, and DDL -- these consumers all filter on `is_fk`. A prediction that lingers in the review list but is never approved has no downstream effect. Approved rows are locked: re-running FK prediction (including a `sweep_stale` refresh) never overwrites a reviewed decision. Use **Sync Knowledge Graph** after reviewing to propagate your decisions.

## Interpreting Ontology Results

The ontology pipeline maps your tables and columns to business concepts defined in industry-standard bundles (FHIR, OMOP, Schema.org) or custom ontologies. Key output tables:

- **`ontology_entities`**: each row maps a table to a business concept (e.g., `dim_patient` -> `Patient`). The `confidence` column (0-1) reflects match certainty and `discovery_method` indicates whether it was keyword-based or LLM-classified. Review entities with confidence below 0.6.
- **`ontology_column_properties`**: assigns a `property_role` to each column in entity-mapped tables -- `primary_key`, `business_key`, `measure`, `dimension`, `temporal`, `geographic`, `label`, `audit`, or `object_property` (foreign reference).
- **`ontology_relationships`**: entity-to-entity relationships (e.g., `Encounter` references `Patient`) derived from FK predictions and column analysis.

See [docs/DOMAIN_ONTOLOGY_ARCHITECTURE.md](docs/DOMAIN_ONTOLOGY_ARCHITECTURE.md) for the full architecture and bundle comparison.

## Data Privacy

dbxmetagen sends the following to the configured LLM endpoint during metadata generation:

- Table and column names, data types, and schema structure (always)
- Sample row data (when `allow_data=true`, the default)

Set `sample_size=0` to send no sample rows to the model; schema and column metadata are still sent. PII/PHI data values are never logged by the pipeline -- only metadata about detections (classification, type, confidence).

## Ontology Bundles and Deployment

Use **one ontology bundle per output schema**. This keeps entities, edges, column properties, and the vector index internally consistent.

If your data spans multiple domains (e.g., clinical + financial), deploy to **separate output schemas** per bundle:

- `catalog.metadata_clinical` with `ontology_bundle=fhir_r4`
- `catalog.metadata_financial` with `ontology_bundle=schema_org`

Switching `ontology_bundle` on the same schema between runs works but creates orphaned downstream data (stale docs, edges, embeddings). Clean up by enabling `sweep_stale_docs=true` and `sweep_stale_edges=true` on the next pipeline run, or see "Cleaning Up Previous Runs" below.

### Deployments

A **Deployment** (app: More > Deployments) saves that pairing once: source tables (`catalog.schema.table` or `catalog.schema.*`), an ontology bundle (or **None**), a domain taxonomy, and the output schema it owns. When you launch Generate Metadata or the analytics pipeline from a Deployment, the server fills in the tables, ontology, domain and output schema from the registry.

Rules the app enforces:

- One Deployment per output schema, and a source table belongs to at most one Deployment (generation writes comments and tags back to the source).
- An output schema that already holds ontology output keeps its ontology. To change the ontology, including turning it off, create a new Deployment with a fresh output schema. The old one stays intact until you deactivate it.
- A Deployment can't take over a schema that holds another ontology's output.
- A launch whose tables resolve to nothing is refused.

Output schemas must already exist. An admin creates each one and grants access:

```bash
scripts/grant_app_permissions.sh -t <target> -p <profile> --schema my_catalog.metadata_commercial
```

Customer context, acronyms, column descriptions and imported ontologies stay in the app's home schema and apply to every Deployment. Jobs read them from there through the `context_catalog_name` / `context_schema_name` job parameters, which default to the output schema when you run jobs directly.

The header has a **Deployment** picker. Each browser tab works on one Deployment's output schema at a time: review, knowledge base, ERD, metric views, Genie, downloads, agent chat and job launches all use that schema. Tabs are independent, and a new tab starts with your last choice. With no Deployments, the picker is hidden and the app works on its home schema as before.

To grant the app on every Deployment's output schema at once:

```bash
scripts/grant_app_permissions.sh -t <target> -p <profile> --all-deployments
```

Current limits: the Lakebase graph sync runs only for the home schema, so graph views for other Deployments read Unity Catalog directly (slower). Each job still runs one at a time across all schemas. The registry is enforced for app launches; jobs run from the CLI or a schedule take their parameters as given. The Deployment picker chooses a working context and is not an access boundary.

## Cleaning Up Previous Runs

Check edge counts by source system to diagnose graph issues:

```sql
SELECT source_system, COUNT(*) FROM {catalog}.{schema}.graph_edges GROUP BY 1;
```

Common cleanup scenarios:

- **Too many similarity edges**: delete and let the pipeline regenerate with ANN (the default):
  ```sql
  DELETE FROM {catalog}.{schema}.graph_edges WHERE source_system = 'embedding_similarity';
  ```

  Or re-run the analytics pipeline with `sweep_stale_edges=true`.
- **Orphaned ontology data after bundle switch**: enable "Sweep stale docs" in the Advanced Metadata tab (passes `sweep_stale_docs=true`) and run with `sweep_stale_edges=true`.
- **Full reset**: drop the output schema and re-deploy. The pipeline will recreate all tables.

## Scaling

Processing time depends on table count, column width, cluster size, and parallelism. Order-of-magnitude estimates for comment mode:


| Tables        | Estimate            | Recommended parallelism |
| ------------- | ------------------- | ----------------------- |
| 10-100        | Minutes             | 1 task (default)        |
| 1,000-5,000   | Hours               | 5-10 parallel tasks     |
| 10,000-50,000 | Many hours to a day | 50+ parallel tasks      |


Key tuning knobs: `columns_per_call` (default 10 -- higher reduces LLM calls for wide tables), `sample_size` (rows per prompt), and multi-task parallelism via the control table. Similarity edges use ANN by default (`use_ann=True`) to avoid quadratic scaling. See [docs/CONFIGURATION.md](docs/CONFIGURATION.md) for all parameters.

## API Reference

Core functions exported by the `dbxmetagen` package:


| Function                                              | Description                                             |
| ----------------------------------------------------- | ------------------------------------------------------- |
| `main(kwargs)`                                        | Entry point for metadata generation (comment/PI/domain) |
| `build_knowledge_base(spark, catalog, schema)`        | Build table-level knowledge base from generation log    |
| `build_column_knowledge_base(spark, catalog, schema)` | Build column-level knowledge base                       |
| `build_schema_knowledge_base(spark, catalog, schema)` | Build schema-level knowledge base                       |
| `extract_extended_metadata(spark, catalog, schema)`   | Extract system metadata via DESCRIBE EXTENDED           |
| `build_knowledge_graph(spark, catalog, schema)`       | Build graph nodes and edges from KB tables              |
| `generate_embeddings(spark, catalog, schema)`         | Generate vector embeddings for graph nodes              |
| `build_similarity_edges(spark, catalog, schema)`      | Create similarity edges from embeddings                 |
| `build_ontology(spark, catalog, schema)`              | Discover and store business entities                    |
| `validate_ontology(spark, catalog, schema)`           | Validate discovered entities                            |
| `run_profiling(spark, catalog, schema)`               | Profile tables and columns                              |
| `compute_data_quality(spark, catalog, schema)`        | Compute data quality scores                             |
| `predict_foreign_keys(spark, catalog, schema)`        | Predict FK relationships using AI + heuristics          |
| `build_vector_index(spark, catalog, schema)`          | Build or refresh Vector Search index over metadata      |
| `build_genie_space(spark, catalog, schema)`           | Create Genie space from knowledge base                  |
| `generate_semantic_layer(spark, catalog, schema)`     | Generate metric view definitions                        |
| `classify_columns_geo(spark, catalog, schema)`        | Geographic column classification                        |


## Notebooks

All notebooks live in `notebooks/`. The primary entry point is `generate_metadata.py` (used by all DAB jobs for comment, PI, and domain generation). Analytics notebooks (KB, graph, profiling, ontology, FK prediction, etc.) are orchestrated by the DAB pipeline jobs listed below.

## Configuration

### Quickstart (pip install)

When installed via pip, default configurations for domain classification and ontology are bundled in the wheel. Override by passing `domain_config_path` or `ontology_config_path` as kwargs.

### Full deployment (DAB)

Settings are in `variables.yml`. Key options:


| Setting                    | Default                        | Description                                                                                                                                                                                        |
| -------------------------- | ------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `catalog_name`             | (required)                     | Unity Catalog name                                                                                                                                                                                 |
| `schema_name`              | `metadata_results`             | Output schema                                                                                                                                                                                      |
| `model`                    | `databricks-claude-sonnet-5-5` | LLM endpoint for generation; `databricks-claude-sonnet-4-6` also works. Claude 5.x ignores `temperature`                                                                                                                                                                   |
| `mode`                     | `comment`                      | Generation mode: `comment`, `pi`, or `domain`                                                                                                                                                      |
| `apply_ddl`                | `false`                        | Apply generated metadata directly to Unity Catalog                                                                                                                                                 |
| `allow_data`               | `true`                         | Set `false` to prevent data from being sent to LLMs                                                                                                                                                |
| `node_type`                | `i3.2xlarge`                   | Job cluster node type. Change for Azure (`Standard_D8s_v3`) or GCP (`n2-highmem-8`)                                                                                                                |
| `include_deterministic_pi` | `true`                         | Enable SpaCy/Presidio for rule-based PI detection (default model: `en_core_web_md`; set `spacy_model_names=en_core_web_lg` for higher accuracy -- see [Configuration docs](docs/CONFIGURATION.md)) |
| `federation_mode`          | `false`                        | Enable for federated catalog sources (Redshift, Snowflake)                                                                                                                                         |


For full reference, see [docs/CONFIGURATION.md](docs/CONFIGURATION.md).

**Customer Context**: inject domain-specific knowledge (glossaries, naming conventions, business rules) scoped by catalog/schema/table/pattern to improve generation quality. Manage context entries via the app's Generate Metadata page or YAML files in `configurations/customer_context/`.

## Dashboard App

The app is in `apps/dbxmetagen-app/` and provides a FastAPI backend with a React frontend. Deployed via DAB. Navigation is organized into three categories:

**Design:**

- **Generate Metadata** -- Trigger core (descriptions, sensitivity, domain) and advanced (ontology, FK, knowledge graph) jobs with model selection, Customer Context management
- **Define Metrics** -- Auto-generated metric views with SQL expression autofix, KPI Library grouped by Question Profile
- **Build Genie Space** -- Create and configure Genie spaces with auto-generated instructions and example SQL queries

**Review:**

- **Review & Apply** -- Browse, edit, approve, and apply generated metadata back to Unity Catalog
- **Coverage** -- Schema-wide metadata coverage summary and completeness metrics

**Explore:**

- **Agent** -- Deep analysis chat with GraphRAG, graph explorer, semantic search, and MLflow trace links
- **Entity Browser** -- Entity-first navigation with conformance view

**Permissions model:** The app uses two separate identities. The **app service principal** (SPN) controls what the app UI can *read* -- it needs SELECT on your catalog to browse tables, coverage, metadata, and graph data. The **job run identity** controls what jobs can *write* -- jobs run as the identity you **deploy as** (the user or service principal that runs `databricks bundle deploy`; DAB auto-types it), and need CREATE TABLE, ALTER TABLE, and SET TAGS on the target catalog. To run jobs as a service principal, deploy as that SP; to run them as a *different* SP than the deployer, see the advanced path in [docs/PERMISSIONS.md](docs/PERMISSIONS.md). This means a user can see metadata in the app even if they don't have permission to generate or apply it, and conversely, the app SPN doesn't need write access to your tables. UC grants for the app SPN are applied by `scripts/grant_app_permissions.sh` (run after each deploy). See [docs/PERMISSIONS.md](docs/PERMISSIONS.md) for the full permissions reference including OBO mode, Vector Search, and end-user access.

**Generate UC Pages (opt-in, `enable_uc_pages=true`):** Draft Unity Catalog [Pages](https://docs.databricks.com/aws/en/uc-semantics/pages), the governed definitions of business concepts that Genie treats as authoritative, from a prompt plus everything dbxmetagen already knows about a scope. A Page covers **one** concept: an entity, a term or acronym, the *meaning* of a metric (the calculation stays in its metric view, which the Page links), a business rule, or a process. Table documentation belongs in UC wikis and grouping belongs in Domains; data-product overview Pages are available as an explicit opt-in.

- **Plan → curate → write → review → publish.** The planner proposes candidate concepts with triage flags (duplicate, table-shaped, low evidence, conflicting sources). You select, rename, re-kind, merge or discard, then write only what you approved.
- **Provenance.** Every input is citable evidence with an authority class: *human* (customer context, acronyms, ingested documents, steward-reviewed metadata), *governed* (deployed metric views, confirmed relationships) or *inferred* (AI-generated metadata). Each statement records the evidence it rests on. Candidates backed only by inferred evidence are shown but not selected, because a published Page outranks the tables it describes in Genie.
- **Editable system of record.** Plans, drafts, quality scores, provenance and UC sync state live in `page_runs`, `page_drafts`, `page_evidence`, `page_sources`/`page_source_chunks` and `uc_pages_log` in the results schema. Edit them in the app or with SQL.
- **Objective quality.** Deterministic checks (definition form, conciseness, citation coverage, assets in scope, PII) plus an independent reviewer model (`uc_pages_judge_model`, a single endpoint or an averaged panel), with one automatic revision pass that is kept only if it scores higher.
- **Safe publishing.** Draft by default; links to tables, metric views, related Pages and source URLs are reconciled on every publish; Pages edited in UC since the last publish are never silently overwritten. The publishing identity needs Page permissions on the target Domain. With OBO on, the tool currently reports itself unavailable: it calls Pages with the user's token, and Databricks Apps cannot yet request the Pages or Domains API scopes. With OBO off, it runs as the app service principal.

**Deep Analysis Agent:** Natural-language queries using a LangGraph GraphRAG pipeline that combines Vector Search retrieval, multi-hop graph traversal via Lakebase, FK/KB lookups, and LLM-generated data queries. Results include MLflow trace links for observability.

## Jobs


| Job Resource                       | Description                                                                                                                                                                                                                                                                                                    |
| ---------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `metadata_generator_job`           | Single-mode metadata generation (comment, PI, or domain)                                                                                                                                                                                                                                                       |
| `metadata_parallel_modes_job`      | All 3 modes in parallel (comment first, then PI + domain)                                                                                                                                                                                                                                                      |
| `metadata_with_knowledge_base_job` | Metadata generation followed by KB + knowledge graph build                                                                                                                                                                                                                                                     |
| `full_analytics_pipeline_job`      | Full pipeline: KB, graph, embeddings, profiling, ontology, similarity, clustering, FK prediction                                                                                                                                                                                                               |
| `knowledge_base_builder_job`       | Knowledge base and knowledge graph only                                                                                                                                                                                                                                                                        |
| `ontology_prediction_job`          | Ontology discovery and validation                                                                                                                                                                                                                                                                              |
| `profiling_job`                    | Table profiling, quality scoring, and graph quality update                                                                                                                                                                                                                                                     |
| `fk_prediction_job`                | Foreign key prediction with column similarity and AI judgment                                                                                                                                                                                                                                                  |
| `semantic_layer_job`               | Generate metric views and apply to Genie spaces                                                                                                                                                                                                                                                                |
| `sync_graph_lakebase_job`          | Sync graph data to Lakebase for the dashboard                                                                                                                                                                                                                                                                  |
| `build_vector_index_job`           | Rebuild the metadata vector search index (serverless). Deployed with a weekly schedule (Sun 02:00 UTC) but **paused by default** -- unpause in the Workflows UI to keep the index fresh automatically. Without it the index only updates on full pipeline runs or manual "Sync Vector Index" clicks in the app |
| `build_knowledge_graph_job`        | Rebuild knowledge graph nodes and edges (serverless). Use after reviewing foreign keys to propagate approve/reject decisions without re-running the full pipeline                                                                                                                                              |
| `sync_ddl_job`                     | Sync reviewed/edited DDL back to Unity Catalog                                                                                                                                                                                                                                                                 |


## MCP Servers (Coming Soon)

> **Note:** MCP server support is under active development and not yet ready for production use.

dbxmetagen exposes its knowledge base, knowledge graph, and vector index as [Databricks Managed MCP servers](https://docs.databricks.com/aws/en/generative-ai/mcp). Any MCP-compatible client (Cursor, Claude Code, AI Playground) can query your metadata catalog directly. See [docs/MCP_SERVERS.md](docs/MCP_SERVERS.md) for client configuration, the full tool reference, and a walkthrough of how the dashboard's deep analysis agent uses these same data assets.

## Documentation


| Guide                                                                  | Description                                                                                                                                           |
| ---------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| [Configuration](docs/CONFIGURATION.md)                                 | All runtime parameters, ontology bundles, Vector Search, Lakebase, OBO, and community summaries                                                       |
| [Customer Context](docs/CUSTOMER_CONTEXT.md)                           | Context ingestion (upload, decompose, overwrite handling), acronyms & descriptions, retrieval modes (incl. scalable vector), and upload guardrails    |
| [Permissions](docs/PERMISSIONS.md)                                     | Two-identity model (app SPN vs job owner), UC grants, OBO mode, and end-user access                                                                   |
| [Workspace UI Deployment](docs/MANUAL_DEPLOYMENT.md)                   | First-class Databricks Asset Bundles deploy from the workspace UI (peer to the CLI path; the wheel is built in-workspace)                             |
| [Migration Guide](docs/MIGRATION.md)                                   | Upgrading a workspace deployed with the old `deploy.sh` -- one-time cleanup of stale synced files, and what's safe (your generated data is untouched) |
| [Domain & Ontology Architecture](docs/DOMAIN_ONTOLOGY_ARCHITECTURE.md) | Formal vs custom ontology bundles, domain YAML, and how they interact                                                                                 |
| [MCP Servers](docs/MCP_SERVERS.md)                                     | Managed MCP server setup, tool reference, and agent integration                                                                                       |
| [QA Checklist](docs/QA_CHECKLIST.md)                                   | Pre-release validation checklist                                                                                                                      |
| [Dependencies](docs/DEPENDENCIES.md)                                   | Third-party dependency inventory                                                                                                                      |


## Testing

```bash
uv sync                     # core deps (comment/domain modes)
uv sync --extra pi          # spaCy/Presidio libs for PI dev (model installed separately)
uv pip install -r requirements-pi.txt   # the en_core_web_md spaCy model (required for PI mode)
./run_tests.sh              # runs 3 test suites in isolated processes
./run_tests.sh -q           # quick mode (core tests only)

# Bump dependencies (developers only; uv.lock is gitignored)
# 1. Edit pyproject.toml
# 2. uv lock                    # local only; internal proxy on corp laptops
# 3. bash scripts/export_requirements.sh
# 4. Commit pyproject.toml + requirements.txt (not uv.lock)

# Build and test wheel locally
uv build
pip install dist/*.whl
python -c "from dbxmetagen.config import MetadataConfig; print('OK')"
```

DDL regenerator and binary/variant tests must run in separate processes due to import conflicts -- `run_tests.sh` handles this automatically.

Requires DBR 14.3+ (ML runtime recommended for PI detection with spaCy). Serverless runtimes are supported for most operations.

## Troubleshooting

### PyPI / `uv` on Databricks corp laptops vs external customers

**Databricks internal laptops** cannot reach public PyPI. Set in your shell profile:

```bash
export UV_INDEX_URL=https://pypi-proxy.dev.databricks.com/simple
export UV_NATIVE_TLS=1
```

Use that for `uv sync`, `uv lock`, `databricks bundle deploy`, and `./publish.sh`. Local `uv.lock` is gitignored; never commit it (it may contain internal proxy URLs). When bumping deps, export `requirements.txt` with `bash scripts/export_requirements.sh` and commit that file.

**External customers on public PyPI** need no special config — `uv` defaults to public PyPI, and the deploy build hook (`scripts/build_artifacts.sh`) only runs `uv build` (hatchling) and does not use `uv.lock`.

**External customers behind a proxy / on a private PyPI mirror (air-gapped):** the build hook does **not** scrub your environment, so standard `uv`/pip settings flow straight through to `uv build`. Set them in your shell before `databricks bundle deploy` (or in the workspace-UI build environment):

```bash
export UV_INDEX_URL=https://your-private-mirror/simple   # or UV_EXTRA_INDEX_URL
export UV_NATIVE_TLS=1                                    # trust the corporate CA
export HTTPS_PROXY=http://proxy.your-corp:8080           # if you route through an HTTP proxy
```

The **app's runtime `pip install`** (of `apps/dbxmetagen-app/app/requirements.txt`) runs in the Databricks Apps *platform* environment, which this repo cannot configure per-deploy. To route that install at a private mirror, either configure your workspace's package access (a Databricks workspace setting) or add an `--index-url` / `--extra-index-url` line to `apps/dbxmetagen-app/app/requirements.txt.template` and rebuild.

### `bundle deploy` fails downloading from `pypi-proxy.dev.databricks.com`

This URL is only reachable on Databricks internal networks. If you are **not** on a corp laptop, unset any internal proxy:

```bash
unset UV_INDEX_URL
```

If you **are** on a corp laptop, ensure `UV_INDEX_URL` points at the internal proxy (see above), not `pypi.org`.

### `uv sync` fails with `invalid peer certificate: UnknownIssuer`

If you see an error like:

```
error: Request failed after 3 retries
  Caused by: invalid peer certificate: UnknownIssuer
```

This happens because `uv` uses `rustls` by default, which relies on a bundled certificate store rather than the system's native trust store. Corporate proxies and firewalls that inject their own CA certificates are not recognized.

**Fix:** tell `uv` to use the system's native TLS stack:

```bash
export UV_NATIVE_TLS=1
```

Add this to your shell profile (`~/.zshrc`, `~/.bashrc`, etc.) to make it permanent.

### Frontend build (`npm run build`) hangs or fails

Building the React frontend runs `npm install` and `npm run build`. Common issues:

- **npm not installed:** Install Node.js (which includes npm) from [https://nodejs.org/](https://nodejs.org/) or via `brew install node`.
- **npm registry unreachable:** Corporate firewalls or VPNs may block `registry.npmjs.org`. Check your network/proxy settings.
- **npm crashes ("Exit handler never called"):** This is a [known npm 11.x bug](https://github.com/npm/cli/issues). Fix by clearing the cache and retrying.
If that doesn't help, downgrade npm: `npm install -g npm@10`

**Workaround:** The pre-built frontend (`apps/dbxmetagen-app/app/src/dist/`) is committed to the repo, so if you haven't changed any frontend code you can skip the `npm run build` step entirely and deploy the committed `dist/` directly:

```bash
databricks bundle deploy -t dev -p <your-profile>
```

### Jobs fail with "Instance type not supported" or "NODE_TYPE_NOT_SUPPORTED"

The default `node_type` in `variables.yml` is `i3.2xlarge`, which is an AWS instance type. If you're running on Azure or GCP, job clusters will fail to start.

**Fix:** Update `node_type` in `variables.yml` to match your cloud:


| Cloud | Recommended `node_type` |
| ----- | ----------------------- |
| AWS   | `i3.2xlarge` (default)  |
| Azure | `Standard_D8s_v3`       |
| GCP   | `n2-highmem-8`          |


You may need to try a couple different node types if your organization doesn't have capacity for these in your cloud.

### App serves the wrong config after deploying more than one target to the same workspace

The app is a **singleton by name** in a workspace. Jobs are keyed by ID (dev mode prefixes their
names so targets coexist), but the app resource name is **not** dev-prefixed — so deploying two
targets (e.g. `dev` and `demo`) into one workspace makes both own the single app, and **last deploy
wins**. Symptoms are the app reporting `WAREHOUSE_ID not configured`, OBO disabled, or missing job
IDs, because the last-deployed target's overrides are now active.

**Fix:** set `app_name_suffix` (default `""`, fully backward compatible) in your overrides to run
separate instances in one workspace — it is appended to both the app name and the job-name prefix
(e.g. `-dev`). Alternatively, deploy each target to its own workspace.

### Workspace UI deploy builds a stale or missing wheel

When you deploy from the **workspace UI Deploy button**, the `artifacts.build` hook
(`scripts/build_artifacts.sh`) runs in the workspace-hosted build environment, which must have `uv`
and Python 3.11+. If either is missing, the UI deploy can fail or ship a stale wheel / missing
`configurations/`. The **CLI** path builds on your own machine and is unaffected. If you hit this,
prefer the CLI deploy, or see [docs/MANUAL_DEPLOYMENT.md](docs/MANUAL_DEPLOYMENT.md) for the
in-workspace build requirements.

### Applying DDL fails with `PARSE_SYNTAX_ERROR` on every comment

Generated DDL wraps comment text in double quotes (`COMMENT ON TABLE ... IS "Order history"`). When
double-quoted identifiers are enabled, Databricks reads `"..."` as an identifier instead of a string,
so every comment statement fails:

```
[PARSE_SYNTAX_ERROR] Syntax error at or near '"Order history"'. SQLSTATE: 42601
```

On SQL warehouses this is a workspace- or warehouse-level setting that Databricks enables on request,
so it usually shows up only in the app's **Review → Apply** step (which runs on the warehouse) while
jobs on clusters succeed. On classic clusters it comes from
`spark.sql.ansi.doubleQuotedIdentifiers=true` in the Spark config or cluster policy.

**Fix:** apply the comments from the metadata job with `apply_ddl=true` on a cluster that doesn't have
the setting. Alternatively, ask your account team whether it can be turned off for the warehouse the
app uses, or remove it from the cluster's Spark config.

### FMAPI calls fail with `429` / `REQUEST_LIMIT_EXCEEDED`

The model serving endpoint is rate-limiting you. dbxmetagen retries with backoff, but that only
absorbs short bursts; under sustained throttling, tables are marked failed while the rest of the
run continues. See [Foundation Model API limits](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/limits).

**Fix:** Ask your account team to raise the rate limits for the endpoint you're using. 
Until then, run fewer jobs against the same endpoint at once and/or narrow the table scope.

### Some columns have no comment or classification after a successful run

Now and then the model returns malformed structured output for a chunk of columns, for example 25
column names with only 24 descriptions. dbxmetagen won't guess which description goes with which
column, so it writes nothing for that chunk and keeps the rest of the table. The job still
succeeds, and the gap is recorded in `table_processing_log`:

- `status` starts with `Partial success - N of M columns got no metadata ...`
- `columns_expected`, `columns_missing`, and `missing_columns` give the counts and the column names
  (the name list is capped at 100).

Find tables that still have gaps. This looks at each table's latest log row, so a table you
already re-ran successfully drops out of the list:

```sql
SELECT full_table_name, mode, status, columns_missing, columns_expected, missing_columns, _updated_at
FROM <catalog>.<schema>.table_processing_log
QUALIFY ROW_NUMBER() OVER (PARTITION BY full_table_name, mode ORDER BY _updated_at DESC) = 1
  AND (columns_missing > 0 OR status LIKE 'Processing failed%')
ORDER BY _updated_at DESC;
```

Each row also carries the job's `run_id`. In the app, Run History marks every run that had failed
or partial tables with a "Completed with issues" badge; click it to see the tables. When the app
tracks a generation run that finishes this way, it also shows a notification (including runs that
finished in the last 24 hours while the app was closed). Failed tables (`status` starting with
`Processing failed`) are reported the same way.

**Fix:** re-run those tables: pass the `full_table_name` values from the query above as
`table_names`. The whole table is regenerated, not just the missing columns, so with `apply_ddl`
on, the columns that were already fine get new comments too (columns in `metadata_overrides.csv`
are never sent to the model). Failures like this are random, so a second run usually fills them.
If a table keeps failing, lower `columns_per_call` (default 10). To get notified outside the app,
save the query above as a [Databricks SQL alert](https://docs.databricks.com/aws/en/sql/user/alerts/)
that fires when it returns rows. Nothing is set up for you by default.

Tables with column gaps stay `completed` in the control table, so
`include_previously_failed_tables` does not pick them up; only tables that threw an error are
marked `failed`.

### Known Limitations

- **`sample_size=0` degrades PI and domain quality.** With no row sampling, PI detection and domain
classification rely on column names, types, and existing comments rather than data values. Keep a
non-zero `sample_size` (or set `allow_data=false` only when you specifically must not send data to
the LLM) for best results.
- **Very large catalogs need tuning.** Defaults are tuned for tens-to-thousands of tables. For
10,000+ tables, raise multi-task parallelism and `columns_per_call` (see [Scaling](#scaling)).
Further throughput/cost work — batching column/table classification LLM calls and batching
`DESCRIBE EXTENDED` via `information_schema` — is planned and is not required for typical runs.
- **Federated sources.** In `federation_mode`, `DESCRIBE EXTENDED`, `ALTER TABLE`, and `SET TAGS` are
disabled and all output is Delta-native; start with a small table set to gauge source-query load
before scaling up.

## Dependencies

The core library and all frontend packages use permissive licenses (Apache 2.0, MIT, BSD, PSF).
The one exception is the app's Postgres/Lakebase driver `psycopg2-binary` (**LGPL v3 with
exceptions**, used unmodified as a dynamically-linked app dependency). See
[docs/DEPENDENCIES.md](docs/DEPENDENCIES.md) for the full package/version/license table.

## License

This project is licensed under the Databricks DB License.

## Acknowledgements

Thanks to James McCall, Diego Malaver, Aaron Zavora, and Charles Linville for discussions around dbxmetagen.

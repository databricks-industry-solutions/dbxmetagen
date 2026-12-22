# Workspace UI Deployment (Databricks Asset Bundles)

Deploy dbxmetagen from within the Databricks workspace using a Git Folder and
the bundle editor's built-in **Deploy** button. This is a **first-class
deployment path**, a peer to the CLI `databricks bundle deploy` -- it runs the
same DAB engine and the same `artifacts.build` hook (so the wheel, app
`requirements.txt`, and `configurations/` are built for you; see Section 4).
Nothing here is a downgraded fallback: no local machine, `uv`, or shell tooling
is required, because the build runs in the workspace.

Use whichever path fits: the **CLI** for scripting/CI and repeatable
multi-workspace deploys, the **Workspace UI** for a self-contained in-workspace
workflow. They target the same bundle and are interchangeable per deploy.

> **Known rough edges (as of this writing).** This path is still being
> hardened alongside the CLI path. Three things to be aware of:
> - **The app is not started by the bundle deploy.** `bundle deploy` (CLI or UI)
>   registers/updates the app but does not deploy its source or start it. After
>   deploying, open **Workspace > Apps > dbxmetagen-app** and click **Deploy**
>   then **Start** (Section 9). Until you do, the running app reflects a previous
>   deploy -- including its old job IDs and OBO consent.
> - **The app may start without its config (env not applied).** On the UI path,
>   the app compute can start but come up **without** `CATALOG_NAME` /
>   `WAREHOUSE_ID` even when your variable overrides were set correctly -- the app
>   shows a "CATALOG_NAME not set" banner. The **CLI** path (`bundle deploy`)
>   applies the env reliably, so if you hit this, deploy with the CLI / `deploy.sh`
>   (or run `databricks bundle deploy` once from a workspace **web terminal**, then
>   Start the app from the Apps page). Known issue under active investigation; the
>   banner is your signal that it happened.
> - **Pick one target per workspace.** The bundle has `dev`, `demo`, and `prod`
>   targets, and there is a single app (`${var.app_name}`) whose `config.env`
>   job IDs are rewritten by whichever target you deploy last. Deploying more
>   than one target to the same workspace makes the app point at one target's
>   jobs while the app service principal may be granted `CAN_MANAGE_RUN` on
>   another's -- surfacing as "job unreachable" errors in the app. Standardize
>   on one target (`dev` is the bundle default) unless you deliberately want
>   parallel deployments.

---

## 1. Prerequisites

- A Databricks workspace with **Unity Catalog** enabled
- A catalog you own or have `CREATE SCHEMA` on
- A SQL warehouse ID (find in SQL Warehouses page)
- Git integration configured (Settings > Developer > Git integration)
- Access to the dbxmetagen GitHub repository

---

## 2. Clone the Repo into a Git Folder

1. In the workspace sidebar, click **Workspace**
2. Navigate to your user folder
3. Click **Create > Git Folder**
4. Paste the repository URL and click **Create Git Folder**

Your repo is now at `/Workspace/Users/<you>/dbxmetagen`.

---

## 3. Set Your Bundle Variables

`databricks.yml`, `apps/dbxmetagen-app/app/app.yaml`, and
`resources/apps/dbxmetagen_app.yml` are **static committed files** -- there is
nothing to generate from a template. You only supply per-workspace values as
**bundle variables**.

The bundle reads per-workspace values from a `variable-overrides.json` at the
path `.databricks/bundle/<target>/variable-overrides.json` (where `<target>` is
`dev`, `demo`, or `prod`). A committed `variable-overrides.example.json` at the
repo root holds the placeholder keys to copy. It contains:

```json
{
  "catalog_name": "my_catalog",
  "schema_name": "metadata_results",
  "warehouse_id": "abc123def456",
  "vs_endpoint_name": "dbxmetagen-vs",
  "enable_obo": false
}
```

> **Why this path (important for the workspace UI):** the bundle engine — whether
> driven by the CLI or the workspace Deploy button — only loads the override file
> from `.databricks/bundle/<target>/`. A plain **repo-root**
> `variable-overrides.json` is silently ignored. The `.databricks/` directory is
> git-ignored, so it is **not** part of your Git Folder clone; you create the file
> in place after cloning (steps below).

**In the workspace UI (Git Folder):** `--var` and `BUNDLE_VAR_*` are CLI-only, so
the ⋮ **Configure variable overrides** editor is your mechanism:

1. Open `databricks.yml` in the workspace editor to bring up the bundle
   deployment view, and select your target (`dev`, `demo`, or `prod`).
2. Click the **⋮** (three-dots) menu next to the **Deploy** button and choose
   **Configure variable overrides**.
3. Fill in `catalog_name`, `schema_name`, and `warehouse_id` (copy the shape from
   `variable-overrides.example.json` at the repo root), then save.

> **Where does this get saved?** The ⋮ editor stores your overrides in a
> **workspace-managed store that the UI deploy reads** — it does **not** write a
> `.databricks/bundle/<target>/variable-overrides.json` file into your Git Folder,
> and it does **not** commit anything to git. This is a **separate store** from
> the CLI's `.databricks/...` file: editing one does not populate the other. So
> **don't go looking for a `.databricks` folder after using the UI editor** — you
> won't see one, and you don't need to create one for the UI path. (Also, that
> folder starts with a dot and the workspace file browser hides it, so "it doesn't
> exist" is doubly misleading.)
>
> If your workspace doesn't show **Configure variable overrides** (older
> workspaces, or the feature not enabled), and you're driving the deploy from a
> workspace **web terminal** (i.e. effectively the CLI), then the file mechanism
> applies: **Create > File**, type the full relative path
> `.databricks/bundle/dev/variable-overrides.json` (the editor makes the
> intermediate folders), and paste the JSON above.

**From the CLI:** the folder won't exist on a fresh clone (`.databricks/` is
gitignored), so create it and copy the example into place:

```bash
mkdir -p .databricks/bundle/dev
cp variable-overrides.example.json .databricks/bundle/dev/variable-overrides.json
# then edit that file with your values
```

Optional keys you may add: `vs_endpoint_name`, `enable_obo`, `node_type`,
`budget_policy_id`, `alert_email` (where job failure alerts go; defaults to the
deploying identity). To apply a **cluster policy**, set the plain string `policy_id`
to your policy ID (requires Databricks CLI >= 1.10.0; empty means policy-free).

**Job identity.** Jobs omit `run_as` and run as the identity that deploys. To run them
as a service principal, deploy **as** that SP -- see
[Deploying to production as a service principal](../README.md#deploying-to-production-as-a-service-principal-cicd)
in the README; set `alert_email` and `app_permissions` when you do. Setting a `run_as`
override on its own does **not** change job identity. Only for the advanced "deploy
as X, run jobs as a different SP Y" path do you add `run_as: ${var.run_as}` to the
job(s) in `resources/jobs/*/*.yml` and set `run_as` to Y; the deployer must then hold
the *Service Principal: User* role on Y **before** deploying (workspace admins are not
exempt; `scripts/grant_app_permissions.sh` grants it).

OBO scopes and app access are complex variables (see `example.env` for all keys):

```json
{
  "enable_obo": true,
  "user_api_scopes": ["files.files", "serving.serving-endpoints", "sql.statement-execution", "dashboards.genie"],
  "app_permissions": [{ "group_name": "your_group", "level": "CAN_USE" }]
}
```

> **OBO gotchas** (only if `enable_obo: true` — default is off):
> - **Re-consent after any OBO change.** The app asks the user to authorize on
>   first visit; a stale cached consent surfaces as auth/scope errors. Open the
>   app in an **incognito window** (or sign out/in) to force a fresh consent.
> - **Scopes are declared by default** (`files.files`, `serving.serving-endpoints`,
>   `sql.statement-execution`, `dashboards.genie`) — you do NOT need to set
>   `user_api_scopes` to use OBO. Declaring scopes requires the workspace's
>   user-token-passthrough feature; if a workspace lacks it, override
>   `user_api_scopes` to `[]` to opt out.

The workspace **host** is not a bundle variable -- the Deploy button uses the
workspace you're in.

---

## 4. The App Wheel and Configurations (built automatically)

**No manual staging is required.** The `artifacts.build` hook
(`scripts/build_artifacts.sh`) builds the wheel, copies it into the app source
dir, regenerates `requirements.txt`, and stages `configurations/` -- and it runs
on **both** the CLI (`databricks bundle deploy`) **and** the workspace Deploy
button. (The workspace bundle editor's Deploy runs the same bundle engine and
executes the build hook; a fresh, timestamp-stamped wheel appears under `dist/`
in your Git Folder on each deploy.) So there is nothing to download from GitHub
Releases and no notebook to run first -- just deploy (Section 6).

> **Caveat (UI deploy):** the build hook (`scripts/build_artifacts.sh`) requires
> `uv` and Python 3.11+ in the environment that runs it. On a CLI deploy that's
> your machine/CI. On a workspace UI deploy it's the DABs-hosted build env — if
> that env lacks `uv` or Python 3.11, the UI deploy can ship a stale or missing
> wheel while CLI works. This has **not been verified end-to-end on a live UI
> deploy**; test it on your workspace before relying on the UI path.

If you ever need to verify the build produced its outputs, check that these
exist in your Git Folder after a deploy:

- `dist/dbxmetagen-<version>+<timestamp>-py3-none-any.whl`
- `apps/dbxmetagen-app/app/dbxmetagen-<version>+<timestamp>-py3-none-any.whl`
- `apps/dbxmetagen-app/app/requirements.txt` (its last line pins that wheel)
- `apps/dbxmetagen-app/app/configurations/`

---

## 5. Update `variables.yml` (Optional)

Most defaults in `variables.yml` work out of the box. Review and update
if needed:

| Variable | When to change |
|----------|---------------|
| `node_type` | Azure (`Standard_D8s_v3`) or GCP (`n2-highmem-8`) users -- default is AWS `i3.2xlarge` |
| `model_endpoint` | To use a different foundation model |
| `federation_mode` | Set `true` for federated catalogs (Redshift, Snowflake via UC) |
| `ontology_bundle` | Change to `healthcare`, `financial_services`, etc. |

You do **not** need to set `catalog_name`, `schema_name`, or
`warehouse_id` here -- those are already set in `databricks.yml` via the
targets block.

---

## 6. Deploy

1. Open `databricks.yml` in the workspace file editor
2. Click the **Deployments icon** (rocket) in the right sidebar
3. Select a target (e.g. `dev`)
4. Click **Deploy**
5. Review the deployment summary in the confirmation dialog
6. Click **Deploy** again to confirm

The deployment validates the bundle, creates all jobs, and deploys the app in a
**single pass** -- the app service principal receives `CAN_MANAGE_RUN` on its jobs
during the same deploy (no second pass is needed). Status appears in the Project
output window.

<!-- Reconciled: this note previously CONTRADICTED Section 4 (which says the hook
     runs on both CLI and UI). See the caveat in Section 4 -- the workspace UI's
     build environment must have `uv` + Python 3.11 for the hook to succeed, and
     that has not yet been verified end-to-end on a live UI deploy. -->
> **Note:** CLI `databricks bundle deploy` always builds + stages the wheel via the
> `artifacts.build` hook. The workspace Deploy button runs the same bundle engine
> and should run the hook too — but its build environment must provide `uv` and
> Python 3.11+ (see Section 4). If a UI deploy ever ships a stale/missing wheel,
> that dependency is the likely cause.

When deployment completes, deployed resources appear in the
**Bundle resources** pane.

---

## 7. Post-Deploy: Grant UC Permissions to the App

After the first deploy, the app gets a service principal. You need to
grant it access to your catalog/schema.

### Find the app SPN

1. Go to **Workspace > Apps** in the left sidebar
2. Click `dbxmetagen-app`
3. Note the **Service Principal** name (a UUID like `aaaa-bbbb-cccc-dddd`)

### Grant permissions

Run these in the **SQL Editor** or a notebook, replacing `<SPN_UUID>`
with the service principal name from above:

```sql
CREATE SCHEMA IF NOT EXISTS `<catalog>`.`<schema>`;

GRANT USE CATALOG ON CATALOG `<catalog>` TO `<SPN_UUID>`;
GRANT USE SCHEMA ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
GRANT CREATE TABLE ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
GRANT SELECT ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
GRANT MODIFY ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
GRANT READ VOLUME ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
GRANT WRITE VOLUME ON SCHEMA `<catalog>`.`<schema>` TO `<SPN_UUID>`;
```

### If jobs run as a different service principal (advanced `run_as`)

The jobs SP gets the app SP's privileges plus a few create privileges: run the same
statements again with `<SPN_UUID>` replaced by the `run_as` service principal's
application id, and grant it `CAN_USE` on the Vector Search endpoint (section 8).
The jobs also create objects the app never does, so add:

```sql
GRANT CREATE VOLUME ON SCHEMA `<catalog>`.`<schema>` TO `<JOBS_SP_UUID>`;
GRANT CREATE FUNCTION ON SCHEMA `<catalog>`.`<schema>` TO `<JOBS_SP_UUID>`;
GRANT CREATE MATERIALIZED VIEW ON SCHEMA `<catalog>`.`<schema>` TO `<JOBS_SP_UUID>`;
```

Also give it **Can Read** on the bundle folder (Workspace > `<root_path>`, e.g.
`/Workspace/Users/<you>/.bundle/dbxmetagen/prod` > Share); the job notebooks live
there and are otherwise readable only by the deployer.

**Before** the deploy, the deploying user must also hold the **Service Principal:
User** role on that SP (Settings > Identity and access > Service principals > the
SP > Permissions > Grant access). Workspace admins are not exempt; without it every
job create fails with `must have 'servicePrincipal.user' role`.

---

## 8. Post-Deploy: Vector Search Endpoint

The analytics pipeline needs a Vector Search endpoint for embeddings
and deep analysis.

### Create the endpoint

In the workspace left sidebar, go to **Compute > Vector Search** and
click **Create endpoint**. Name it `dbxmetagen-vs` (or whatever you set
for the `vs_endpoint_name` variable), select **Standard** type, and create.

Wait until the endpoint status shows **Online**.

### Grant the app SPN access

Run in SQL Editor or a notebook:

```sql
-- Find the endpoint's numeric ID from the VS page URL or API
-- Then grant via the Permissions API (use a notebook):
```

> **CLI note:** If you deploy from the CLI, `scripts/grant_app_permissions.sh`
> creates the endpoint and grants `CAN_USE` automatically. For the workspace-UI
> path, do it manually as below.

Open the Vector Search endpoint in the workspace UI, click **Permissions**, and
add the app service principal with **CAN_USE** access.

---

## 9. Start the App

1. Go to **Workspace > Apps** in the left sidebar
2. Click `dbxmetagen-app`
3. Click **Deploy** on the app (the workspace UI's app Deploy button), then
   **Start**. A bundle deploy registers the app but does not deploy its source
   or start it -- from the CLI this is `databricks bundle run dbxmetagen_app`.

The app is now accessible at the URL shown on the Apps page.

---

## 10. Updating / Redeploying

To update an existing deployment:

1. Pull latest changes from Git (right-click Git Folder > **Pull**)
2. If the wheel version changed, re-run the staging notebook (step 4)
3. Open `databricks.yml` > Deployments panel > **Deploy**

Deployment is idempotent -- it updates existing resources in place. There is no
second deploy pass: the app service principal's `CAN_MANAGE_RUN` on jobs resolves
within a single deploy.

---

## 11. Teardown

### Remove bundle resources

Open `databricks.yml` > Deployments panel > right-click the target >
**Destroy** (or redeploy with resources removed).

Alternatively, delete the app and jobs manually from their respective
workspace pages.

### Revoke UC permissions

```sql
REVOKE USE CATALOG ON CATALOG `<catalog>` FROM `<SPN_UUID>`;
REVOKE USE SCHEMA ON SCHEMA `<catalog>`.`<schema>` FROM `<SPN_UUID>`;
REVOKE CREATE TABLE ON SCHEMA `<catalog>`.`<schema>` FROM `<SPN_UUID>`;
REVOKE SELECT ON SCHEMA `<catalog>`.`<schema>` FROM `<SPN_UUID>`;
REVOKE MODIFY ON SCHEMA `<catalog>`.`<schema>` FROM `<SPN_UUID>`;
```

### Delete Vector Search endpoint

Delete from **Compute > Vector Search** in the workspace UI.

### Drop schema (optional -- DESTRUCTIVE)

Only if you want to delete **all tables** in the metadata schema:

```sql
DROP SCHEMA IF EXISTS `<catalog>`.`<schema>` CASCADE;
```

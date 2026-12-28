# Support Insights

A local Trino/Iceberg data-movement example for [etl-craft](https://github.com/etl-craft/etl-craft).
The project defines the S8.B pipelines for MongoDB, Kafka and MinIO ingestion, reference
history, normalized ODS, the six-hour SI_DM mart, four steward upload pipelines and nightly
Iceberg maintenance.
Execution order,
schedules and actions live in `project/config/`; managed SQL remains read-only SELECTs.
The configuration workflows are described under [Configuration through CI](#configuration-through-ci);
[Full-stack acceptance](#full-stack-acceptance) covers the candidate workflow and its runner; the
acceptance checks and the mixed-quality matrix remain S8.F/H.

Only business-rule **REJECT** flags exclude rows from ODS. INCOMPLETE and REPORT rows remain
eligible. The [project guide](project/README.md) describes the source mappings and reference seeds.

## Getting started

1. Check the [workstation and versions](#workstation-and-versions): Docker, k3d, kubectl, Git,
   uv, OpenSSL, and access to PyPI.
2. [Start the stack](#start-the-stack) and [bootstrap the project](#bootstrap-the-project).
   `sh infra/bootstrap/up.sh` does both without prompts and ends with schedules enabled.
3. Operate it: [environments](#environments), [browser single sign-on](#browser-single-sign-on),
   and [configuration through CI](#configuration-through-ci) for config changes.
4. Exercise it: the [local checks](#local-checks), the [scenarios](#scenarios) with their
   feature coverage matrix, the [views](#views), [stewardship](#stewardship-checks) and
   [maintenance](#run-maintenance-safely).

For etl-craft itself, start with its
[Quick Start](https://docs.etl-craft.dev/quick-start/); this repository is the production-shaped
project to model your own on.

## Layout

- `project/`: team-owned connector, config CSV directory, SQL/Python/validation scripts,
  project migrations and folder-addressed reference seeds.
- `generators/`: retained three clients, bounded generation, SQLite state and Gamma webhook.
- `infra/kubernetes/`: S7.F role manifests, deployment-specific patches, sources and warehouse.
- `infra/bootstrap/`: cluster, local images, source policies and Trino schema bootstrap.
- `reference/legacy-sql/`: reference only, never executed by this deployment.

## Workstation and versions

This workstation has 14 GiB RAM, 12 cores, 15 GiB zram and a 16 GiB NVMe swapfile.
Use Docker with the buildx plugin (the build scripts require BuildKit), k3d 5.9.0, kubectl 1.37.2, Git, uv and OpenSSL. No Helm is required.
The cluster pins k3s v1.35.5-k3s1 and CloudNativePG 1.28.1's release manifest.
The service manifests pin their image versions. Local images have imagePullPolicy Never
for package roles; the generator tag is imported into the node. The engine has three PostgreSQL instances,
one required synchronous standby, and a transaction-mode PgBouncer Pooler for the two UI copies.
The controller and notification listeners connect directly to `engine-rw`.

The resident demo installs an exact etl-craft version from PyPI. It prefers final releases
once one exists. Before then it selects the newest available prerelease. The host CLI and the
role images use the same version. Role images layer the demo on the corresponding GHCR base,
or install an exact PyPI requirement when the matching base is unavailable.

## Start the stack

This section describes the existing bootstrap on a fresh, explicitly provisioned PROD
platform. Select `ETL_CRAFT_PROFILE=prod` and supply the existing lake credentials
as `LAKE_PROD_ACCESS_KEY_ID` and `LAKE_PROD_SECRET_ACCESS_KEY` before bootstrapping.
Use the planned deployment procedure for the running demo. The fresh bootstrap below
creates infrastructure. Run from this repository. Stop the package development services first. Keep test temporary
files on disk at `$HOME/.cache/etl-craft/tests/tmp-codex`, use at most two workers and one suite.

Run `sh infra/bootstrap/up.sh` for a first install. `--fresh` is a manual tool that deletes
the demo and its data; an upgrade never needs it. To recreate the existing demo, run:

```sh
sh infra/bootstrap/up.sh --fresh
```

The rebuild deletes the `support-insights` k3d cluster and its data. It retains the registered
runner, the admin password in `.state/admin-password`, saved tokens, and the recorded demo
users. The script provisions the warehouse, TLS, configured SSO, and project, enrolls the
agents, and enables schedules. The lake credentials can be supplied in the environment or
reused from the private bootstrap state. Load `.state/kubeconfig` to target the rebuilt cluster
explicitly.

The controller is headless with a 1 GiB limit. Its S7.F Recreate strategy stops the old
controller before starting the replacement; two active controllers are refused. Three ingestion agents expose one Python slot
and nine warehouse agents expose one warehouse slot, each with a 256 MiB limit. The package's
explicit Python slot override preserves CPU, total-slot and measured process-floor guards;
The ingestion tasks declare `MEMORY_REQUEST_MB` within those agents’ capacity.

Open [the UI](http://localhost:8080/ui), [generators](http://generator.localhost:8080)
and [Mailpit](http://mail.localhost:8080). The UI and the command line use plain HTTP on this
machine, like `etl-craft ui` (`http://localhost:8730`); a browser and the CLI accept HTTP to `localhost`
only. The agents inside the cluster reach the controller over TLS with the demo CA (`.state/tls.crt`,
mounted by a ConfigMap); nothing on your machine needs to trust it.
All host ports bind to loopback. Credentials in service manifests are local demo credentials.
Production separates the warehouse from the Engine DB and supplies managed credentials/TLS.

## Bootstrap the project

Keep schedules disabled while installing a fresh project. Set the email routing as an admin.
The controller sends through this channel when a subscribed pipeline ends FAILED, and
Alpha's condition alert sends through it when its MongoDB load fails.
See the package's [alerts guide](https://docs.etl-craft.dev/dev/guides/alerts/).

First deploy a project copy without seeds. Keep `columns.csv` in the copy because task lineage
references those columns. Then run SI_SETUP to create its managed targets. Warehouse schemas come from `infra/bootstrap/warehouse.sql`.

```sh
# Use the exact host CLI installed by up.sh.
export PATH="$PWD/.state/cli/venv/bin:$PATH"
export ETL_CRAFT_TOKEN="$(cat .state/host-token)"
etl-craft --api http://localhost:8080 alert-channel set --project support_insights \
  --name support_team --kind EMAIL --recipients on-call@example.test --reason 'Demo failure alerts'
bootstrap_project=$(mktemp -d)
cp project/craft-connector.yml "$bootstrap_project/"
cp -R project/config project/python_scripts project/sql_scripts project/validation_scripts "$bootstrap_project/"
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir "$bootstrap_project" --plan
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir "$bootstrap_project"
etl-craft --api http://localhost:8080 --project support_insights run \
  --pipeline-code SI_SETUP --init-only --run-key bootstrap-setup --reason 'Demo bootstrap'
```

Wait for that exact run to end SUCCESS using `status --pipeline-code SI_SETUP --run-id ID`.
Deploy the full project to load the seeds and refresh the pipelines.
Remote deploy does not send or apply `migrations/`. Have the deployment administrator apply any
reviewed project migrations on the controller's host. [Remote CLI guide](https://docs.etl-craft.dev/dev/guides/remote-cli/)

```sh
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir project --plan
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir project
etl-craft --api http://localhost:8080 --project support_insights run \
  --pipeline-code SI_REFERENCE --init-only --run-key bootstrap-reference --reason 'Demo bootstrap'
# Wait for this exact SI_REFERENCE run to end SUCCESS before enabling schedules.
kubectl patch configmap support-insights-environment --type merge \
  -p '{"data":{"ALLOWED_AUTO_RESTARTS":"SCHEDULE|ALWAYS"}}'
kubectl rollout restart deployment/etl-craft-controller deployment/etl-craft-ui
# Deploy builds the catalog; add the warehouse comparison once the tables exist.
etl-craft --api http://localhost:8080 --project support_insights lineage --re-parse
etl-craft --api http://localhost:8080 --project support_insights generate-docs --with-warehouse
kubectl exec craft-admin -- etl-craft logout
kubectl delete pod craft-admin
```

The controller/API host configuration resides on the project PVC. Uploads and processed uploads
share one mount across both UI copies and the controller. The project guide covers maintenance
pauses and source policies.

## Apply a deployed version

Each deployment resolves one exact PyPI version. If the running version differs, it builds and
imports the role images, stops etl-craft processes for migration, then applies the manifests and
rolls the workloads. The deploy then brings the host CLI to the same version. Its Python
installation lives under `.state/cli` so the host and runner use the same interpreter. With the
same version, deploy applies the infrastructure and project with the existing images and repairs
the host CLI if it is missing or stale.

Every published etl-craft version, alphas included, upgrades the Engine DB in place with
`etl-craft migrate`. If migration refuses, the deploy names both versions and fails with the
migration error, which is an etl-craft defect to report; the old version stays stopped and
nothing is rebuilt. See the
[Engine DB upgrade guide](https://docs.etl-craft.dev/dev/deploying/engine-db/#upgrading).

## Environments

Select a profile explicitly with `ETL_CRAFT_PROFILE=dev|sit|uat|prod`. When the
controller, UI or agent loads the connector, etl-craft refuses missing, empty and
unrecognized selections before loading connection settings.
The connector keeps the four profiles together. `Profile` selects the environment.
`Deployment.Topology` selects the sizing shape, and `Object_store` names a store. Schedules and calendars belong to each
project's metadata. The profile selects the database, Trino catalog, SMTP sender, runtime
limits, retention, and catalog visibility. Every profile shows task code and definitions.
A team can disable this per profile with `Docs_site.<profile>.Show_code: false` and `Show_ddl: false`.

| Profile | Use | Audit mirror | Alert recipient |
| --- | --- | --- | --- |
| dev | Manual development and low-volume feeds | Off | `dev-team@example.test` |
| sit | Deterministic acceptance and recovery drills | On | `dev-team@example.test` |
| uat | Approved business validation with small feeds | Off | `dev-team@example.test` |
| prod | Scheduled workloads, steward uploads, and Gamma webhooks | On | `on-call@example.test` |

Each environment deploys the same config files; everything that differs between environments
lives in the connector profile:

| Setting | dev | sit | uat | prod |
| --- | --- | --- | --- | --- |
| `Orchestration.Task_timeout_seconds` | 1800 | 1200 | 900 | 600 |
| `Orchestration.Retries` | 2 | 2 | 1 | 1 |
| `Orchestration.Enforce_sla` (SLA_BREACH alerts) | off | off | on | on |
| `Orchestration.Db_pool_size` | 2 | 2 | 2 | 10 |

The config files carry every column the package defines, including the empty ones, so a
reviewer sees each choice. `tables.csv` and `columns.csv` document every table and column
(the catalog shows them). `pipelines.csv` sets `SLA_IN_HOURS` from measured PROD durations:
a quarter hour for the 15-minute Alpha and Beta loads, an hour for SI_DM and maintenance,
half an hour for reference and views. Gamma has none: a run lasts as long as its object
events keep arriving. The alert tasks of scheduled pipelines subscribe to
`FAILURE|SLA_BREACH|LOST`, the upload-driven ones to `FAILURE|LOST`. These are end alerts:
they do not appear in their pipeline's runs, only in their own alert run after a run ends.
`SI_CLIENT_ALPHA.alpha_source_alert` is a condition alert instead
(`RUN_CONDITION = alpha_source_to_lnd.FAILED`): it appears in every Alpha run, mails inside
the run when the MongoDB load fails for good, and is skipped otherwise. The project uses no
business calendar: support runs every day, so `calendars.csv` and `calendar_holidays.csv`
hold only their headers.

The package selects artifact and log locations from the same connector that the controller,
UI and agents load. PROD keeps the existing bundle and log prefixes and Engine DB name. The
warehouse database is `support_insights` on every warehouse: a Trino, Snowflake or Databricks
catalog, a PostgreSQL database or a DuckDB file. Lower profiles declare distinct prefixes,
PostgreSQL logins and Trino catalogs, such as `support_insights_dev`. Set `ENGINE_JDBC_URL` on each
Engine DB client. The UI uses PgBouncer and the controller uses the direct database service.
Inject `ENGINE_PASSWORD`, the selected
`LAKE_<PROFILE>_ACCESS_KEY_ID`, `LAKE_<PROFILE>_SECRET_ACCESS_KEY` and `PRIVACY_HMAC`
through the Engine DB clients' Kubernetes secrets. API-only agents get their own tokens
and the warehouse credentials they use. The in-cluster agent API URL goes through Traefik
for TLS. Lower environments declare password-authenticated
Trino and use `WAREHOUSE_<PROFILE>_SECRET`. The resident PROD profile retains its current
Trino connection until the owner approves the TLS and PASSWORD cutover.

The ingestion agents receive MongoDB and Gamma source credentials from the
`etl-craft-source-credentials` Kubernetes Secret. The scripts read their environment.
The demo operator rotates the source accounts through `infra/bootstrap/configure.sh` and
restarts the ingestion agents so they read the new Secret version.
Alpha uses a read-only MongoDB identity for the Support Insights database. Gamma uses a
read-only identity for the Gamma bucket.
The generator retains its publishing credentials and the lake retains its own key.

For a local command, select the deployment and use the connector directly. Set that
deployment's connection and credential variables before running a local host command.
Use `--project support_insights` for project actions. Engine DB setup uses the same connector
before the project is registered.

```sh
export ETL_CRAFT_PROFILE=dev
export ALLOWED_AUTO_RESTARTS=NONE
etl-craft --config project/craft-connector.yml --project support_insights doctor
```

The environment administrator sets the project-scoped alert channel through etl-craft.
Use `on-call@example.test` for PROD and `dev-team@example.test` for DEV, SIT and UAT.
The SMTP sender comes from the connector.

```sh
etl-craft --api "$ETL_CRAFT_API" --project support_insights alert-channel set \
  --name support_team --kind EMAIL --recipients dev-team@example.test \
  --reason 'Route lower-environment failures to the development team'
```

Request access through the deployment admins. They issue a project binding through
an audited admin command. Developers manage DEV, run SIT, and view UAT and PROD.
PROD operators can run pipelines. UAT and PROD stewards can upload only to their
assigned steward pipelines. Deploy identities are project-scoped service accounts.

Slice 1 supplies the four profile definitions. Slice 2 provisions and verifies four
concurrent isolated deployments on the shared data platforms. The resident PROD
deployment supports read-only, bounded acceptance. Run recovery drills in SIT after
its isolated deployment is available.

### Roll out an approved PROD change

Capture the current ConfigMaps, Kubernetes Secrets, image references, and bootstrap state
in a private `.state/rollout-<UTC>/` directory. Record the project's environment metadata
and the currently published bundle if the rollout changes either one. Keep the directory
out of Git and out of logs.

Pause the project through the package, using the PROD API and operator credentials.

```sh
etl-craft --api "$ETL_CRAFT_API" --project support_insights --yes pause \
  --active-runs FINISH --reason 'Approved Support Insights PROD rollout' --format json
```

Record the control IDs. Wait with a deadline for every `IN-PROGRESS` and `QUEUED` run to
leave those states, including an admitted Gamma run waiting for an event. If a run cannot
finish, stop the rollout and report the run ID. Do not cancel the run to make the check pass.

Apply the approved image and configuration. Verify the running pods, run `etl-craft doctor`,
and check the connector profile and the project's type, name, and governance. Resume the
pipelines through the same API and record the resume control IDs.

```sh
reason='Resume after Support Insights PROD verification'
for pipeline in SI_CLIENT_ALPHA SI_CLIENT_BETA SI_DM SI_MAINTENANCE; do
  etl-craft --api "$ETL_CRAFT_API" --project support_insights --yes resume \
    --pipeline-code "$pipeline" --then wait --reason "$reason" --format json
done
for pipeline in SI_CLIENT_GAMMA SI_REFERENCE SI_SETUP SI_STEWARD_BUSINESS SI_STEWARD_DS_AGENTS \
    SI_STEWARD_DS_CUSTOMER_TYPES SI_STEWARD_DS_SUPPORT_AREAS SI_VIEWS; do
  etl-craft --api "$ETL_CRAFT_API" --project support_insights --yes resume \
    --pipeline-code "$pipeline" --reason "$reason" --format json
done
```

`--then wait` skips the scheduled ticks missed while paused; it is refused for the unscheduled
pipelines, which have no ticks to skip, so they resume without it.

After one complete cycle, run the full default PROD acceptance. `s8f-runs` needs a successful
run of every client, SI_DM, SI_REFERENCE and SI_VIEWS since the time given to `--since`: wait
for the next six-hourly SI_DM run and a Gamma run to end, and run SI_REFERENCE and SI_VIEWS
once by hand. Record the run IDs and
timings. If the rollout or acceptance fails, restore the backed-up configuration, Secrets,
image references, and bootstrap state. Replace the affected pods so they load the previous
Secret versions, verify the restored deployment, and resume the pipelines.

## Browser single sign-on

To enable optional browser SSO, set `Docs_site.External_url` to the public HTTPS origin
in `project/craft-connector.yml`. Between `Docs_site` and `Object_stores`, add the
following top-level section with the same origin before `/dex`.

```yaml
Auth:
  Oidc_issuer: https://your-domain.example/dex  # value
  Oidc_client_id: etl-craft  # value
  Oidc_bind_by_email: true  # value
  Browser_state_secret: BROWSER_STATE_SECRET  # variable
```

Run `sh infra/bootstrap/sso.sh https://your-domain.example`. The script registers the
browser callback at `<origin>/ui/signin/callback` and retains `/device/callback` for CLI
login. Forward the tunnel to the shared ingress that routes `/dex` to Dex and other
paths to the UI. Dex's Google callback is `<origin>/dex/callback`.

The script generates the browser state key once, publishes its Kubernetes secret, and
mounts the team-written connector as supplied. A fresh rebuild with a saved origin uses a
private connector overlay and restores the tunnel with the workstation's ngrok configuration
and user service manager when the origin is offline. Local test-user credentials are kept in
ignored `.env.demo-users` with mode 0600. Click **Sign in with SSO**, select the test
user or Google, and return to the app. The CLI still uses device approval.

## Configuration through CI

Metadata is code in `project/config/`. Pipeline, rule and stewardable-pipeline edits are pull
requests; access grants use the package's admin commands outside config CI; retiring a row sets
`ACTIVE_FLAG = 'N'`. Nobody edits the Engine DB by hand.

- **`validate.yml`** runs on every pull request on a GitHub-hosted runner without secrets.
  Run the same local walkthrough with Git and `uv` by invoking `ci/validate.sh`. It installs the
  current PyPI release, initializes SQLite and DuckDB, creates the admin, project, pools
  and email channel, then runs `deploy --plan`, `deploy` and `validate` on a scratch project.
  The real seed files load into DuckDB. `SI_CI_WORK=dir` keeps the scratch folder. It first
  refuses any SQL line over 100 characters (`ci/sql_layout.py check`; a lone string literal may
  run longer) and checks shared SQL against all five warehouse parsers.
  `ci/sql_layout.py same BEFORE AFTER` proves a reformat changed layout only.
- **`deploy.yml`** runs on main pushes, on its schedule, and through **Run workflow** in the
  reviewed `production` environment. It resolves one PyPI version, applies Kubernetes
  manifests, and records the apply output and resolved version in the job summary. The project
  steps plan, deploy, validate, re-parse lineage, rebuild the catalog and run SI_REFERENCE.
  The reference run reason records the selected etl-craft version and workflow URL.
  [Remote CLI guide](https://docs.etl-craft.dev/dev/guides/remote-cli/)

Before the first developer deployment on a fresh cluster, an admin approves the connection
contract and creates the `support_team` alert channel. Follow the admin steps under
[Bootstrap the project](#bootstrap-the-project), including the `alert-channel set` command.
Manage channels and grants outside config CI.

A recreated cluster has a new Engine DB, which knows no earlier token. `up.sh` registers the saved
tokens again (`token create --token-stdin`): the host and agent tokens, and the deploy token in
`.state/github-deploy-token`, so the GitHub secret keeps working. It also recreates the demo USER
accounts recorded in `.env.demo-users` with their passwords and steward access. Only the first
cluster, with no saved deploy token, needs the secret set once:

```sh
sh infra/bootstrap/deploy-token.sh
gh secret set ETL_CRAFT_DEVELOPER_TOKEN --env production < .state/github-deploy-token
```

Create the `production` environment with required reviewers. Set its `ETL_CRAFT_API` variable to
the cluster API address reachable from the self-hosted runner. Set its
`ETL_CRAFT_DEVELOPER_TOKEN` secret to a developer service token with the needed project and
pipeline grants. The workflow passes it through `ETL_CRAFT_TOKEN`. Require `Validate` before
merging a pull request.

## Full-stack acceptance

On the resident PROD deployment, use the existing authenticated CLI session and run
`python3 ci/acceptance.py results --since ISO_UTC --target prod`. Pick a start time
that includes the runs to inspect. The default target is PROD. It checks recorded
runs and published views, and refuses write and fault checks before contacting the deployment.

**`e2e.yml`** is the release candidate's acceptance run on a disposable runner.
It refuses to start if a `support-insights` cluster already exists. The owner
supplies `LAKE_PROD_ACCESS_KEY_ID` and `LAKE_PROD_SECRET_ACCESS_KEY` in the
approval-gated GitHub environment for the disposable run. Start it with **Run workflow**, giving the
candidate wheel's HTTPS link (its GitHub release asset) and SHA-256. After a production reviewer
approves it, the self-hosted runner:

1. verifies the wheel's SHA-256;
2. uses `ci/e2e-bootstrap.sh` to install the verified wheel on the disposable evidence cluster;
3. delivers one 1,000-row batch per client (`ci/e2e-batches.sh`), waits for each client's next run
   and then SI_DM to end SUCCESS, clones the audit tables and publishes the views (SI_VIEWS);
4. runs the acceptance checks (`ci/acceptance.py`), each writing `results/checks/<id>.json` with
   `outcome` and `counts`, or the reason it failed:
   - `s8f-runs`: every run since the start ended well, and each client, SI_DM, SI_REFERENCE and
     SI_VIEWS succeeded at least once;
   - `s8f-incremental`: a second batch per client is read from the stored offsets, and no PRS key
     has two active versions;
   - `s8f-reconcile`: a fresh batch per client reconciles landing, history (read = inserted +
     updated + unchanged + duplicates), this run's changes, the stage and ODS; REJECT-flagged
     keys stay out of ODS and count once however many rules flag them;
   - `s8f-views`: both views hold every client's rows and match the live reference queries in
     `tests/test_views.py`;
   - `s8f-catalog`: the DM's lineage reaches each client's landing table only through SI_DM,
     SI_REFERENCE traces its five copies, every SQL task outside maintenance is traced, and the
     catalog builds;
   - `s8f-partitions`: a record Beta refuses, put in partition 2, fails that partition alone; after
     `mark --offset` past it, `run --recover` reads only partition 2 again, and every landed row
     carries its partition's item key;
   - `s8f-events`: each new Gamma object signals once with its ETag and size, and a repeated
     signal is consumed (`AUD_EVENT_KEYS`) and loaded once;
   - `s8f-recovery`: with MongoDB stopped, an Alpha run fails and its alert reaches Mailpit; once
     MongoDB is back, `run --recover` completes it although its agent is killed (`kill -9`)
     mid-merge, landing each delivered document once, and SI_DM's next window takes the repaired
     run's rows although an earlier window had already closed past its start;
   - `s8f-next-run`: an Alpha run is stopped right after its history merge. The next run reads the
     same documents again, finds them merged already, and still takes every one to ODS;
   - `s8f-window`: SI_DM's window stops at the start of Alpha's held merge, so Beta rows written
     meanwhile wait for the next window; that window, retried after its agent is killed, keeps its
     bounds and gives every changed key one active DM row; a waiting Gamma run does not hold it; an
     empty window advances the cursor; the agents offer 3 ingestion and 9 warehouse slots, Beta's
     agent peaks under 256 MiB (384 MiB on DuckDB, Snowflake and Databricks) and the stack stays near
     13 GB;
   - `s8f-outage`: the warehouse is away for two minutes while Alpha merges and SI_DM opens its window.
     Without an operator the mart gets each of Alpha's rows once, from the run's retry or from the
     next scheduled run, and every try that ended is confirmed stopped. An SI_DM window that opens
     while the warehouse is away stops at Alpha's merge, and its log names that attempt.
   The checks that stop a server or kill an agent start their own runs between schedules, and wait
   for a quiet slot first. S8.F's check 7, the browser checks and S8.H's scenarios
   (`results/scenarios/<id>.json`) follow;
5. uploads the run logs, the catalog and the results as the `e2e-evidence` artifact;
6. writes `example-support-insights.json` (`ci/manifest.py`) for the package release pull request,
   as the package's `release/README.md` describes.

The disposable run uses fresh credentials and deletes only the cluster it created.

The disposable runner creates the cluster through its host's Docker, so it runs on the host, not in the
cluster. `infra/bootstrap/runner.sh` builds it (`infra/runner/Dockerfile` adds pinned k3d and
kubectl) and replaces `si-runner`:

```sh
gh api -X POST repos/etl-craft/support-insights/actions/runners/registration-token --jq .token |
  sh infra/bootstrap/runner.sh
```

The Docker socket makes it root on this machine; it runs only `deploy.yml` and `e2e.yml`, which
never run on `pull_request` and wait for a production reviewer. It mounts this checkout's `.state/`
at the same path, so your CLI, tokens and passwords follow a recreated cluster. Merge its
kubeconfig afterwards with `k3d kubeconfig merge support-insights --kubeconfig-merge-default`.

### One run per warehouse (docker compose)

`ci/warehouse-run.sh` runs the same acceptance once on PostgreSQL, DuckDB, Snowflake or Databricks
as the warehouse, then removes everything it started:

```sh
k3d cluster stop support-insights     # the workstation cannot hold both
sh ci/warehouse-run.sh postgres       # or duckdb; an optional second argument pins the version
```

A cloud run writes Snowflake-managed Iceberg tables, or Databricks Delta tables with UniForm, in the
database `support_insights`, and uses the platform's own PostgreSQL for the Engine DB. Create both
databases first, and give the run their addresses, with a token that may create schemas in the
warehouse. Percent-encode special characters in a user name, password or token:

```sh
export SI_ENGINE_URL='postgresql://USER:PASSWORD@HOST/DATABASE?sslmode=require'

export SI_WAREHOUSE_URL='snowflake://USER:TOKEN@ORG-ACCOUNT/support_insights?warehouse=NAME&role=NAME'
sh ci/warehouse-run.sh snowflake_iceberg

export SI_WAREHOUSE_URL='databricks://token:TOKEN@HOST/support_insights?http_path=/sql/1.0/warehouses/ID'
sh ci/warehouse-run.sh databricks_iceberg
```

The run creates its schemas in both databases, refuses to start when one is already there, and drops
them at the end. etl-craft copies no audit tables on a cloud platform: `ci/hosted.py` lets the
platform share the Engine DB's own, and `aud_mirror` holds views on them.

- **Snowflake** mirrors its Postgres. The role must own the instance and have the application role
  `snowflake.postgres_mirror_admin`, and the instance must be `STANDARD_M` or larger. Create it in the
  AWS region nearest to this machine: the controller, API and agents still run here, so every Engine DB
  call crosses the network, and `etl-craft doctor` says how long one takes.
- **Databricks** reads Lakebase through Unity Catalog, which the run registers as the catalog
  `etl_craft`. Lakebase is too far from this machine for the whole run, so the run uses an Engine DB in
  the stack, copies it to Lakebase when the tasks have ended, and runs the six checks that read audit
  tables there.

It builds the images for the newest etl-craft on PyPI (or the given version), starts
`infra/compose/compose.yml` with fresh random credentials, a fresh Engine DB and warehouse, and a
self-signed TLS proxy for the agents. Then it bootstraps the project as `up.sh` does, delivers the
fixed batches, and runs `ci/acceptance.py --target disposable`, the coverage and run-control checks
and the log collection. Results go to `.state/compose-<warehouse>/results`. The stack and its
volumes are removed at the end; `SI_KEEP=1` leaves them up for inspection. With `SI_EVIDENCE` (an
https link to the uploaded results) it also writes the release manifest.

A cloud platform reports what a run cost only later: Snowflake within
[three hours](https://docs.snowflake.com/en/sql-reference/account-usage/warehouse_metering_history),
Databricks within [about twelve](https://docs.databricks.com/aws/en/admin/system-tables/billing).
Add up the run's hours and record them in its manifest:

```sql
-- Snowflake, as ACCOUNTADMIN; postgres_compute_usage_history has the hosted Engine DB's credits.
SELECT SUM(credits_used) FROM snowflake.account_usage.warehouse_metering_history
WHERE warehouse_name = 'NAME' AND start_time >= '2026-12-26 05:00Z';

-- Databricks: DBUs of the SQL warehouse and, for an Engine DB on Lakebase, of the database.
SELECT billing_origin_product, usage_unit, SUM(usage_quantity) FROM system.billing.usage
WHERE usage_start_time >= '2026-12-26T05:00:00Z' GROUP BY ALL;
```

```sh
manifest=.state/compose-snowflake_iceberg/results/manifest.json
jq '.cost = {warehouse_credits: 0.8, engine_db_credits: 0.05}' "$manifest" > "$manifest.new" &&
  mv "$manifest.new" "$manifest"
```

The checks pick the runtime and warehouse from `SI_RUNTIME` and `SI_WAREHOUSE` (`ci/runtime.py`).
On DuckDB the Gamma webhook lands JSON files that a `read_json` view reads; on Snowflake and
Databricks it inserts through their SQL API. Refusals a run meets
are listed, with their remedies, in etl-craft's `docs/deploying/troubleshooting.md`.

## Local checks

Run the complete offline test suite (every test file that needs no running service) with
`etl-craft[duckdb,ui,excel]`, `pytest`, `pytest-xdist`, `httpx2`, and `generators/requirements.txt`:

```sh
TMPDIR="$HOME/.cache/etl-craft/tests/tmp-codex" ci/validate.sh
```

Or run `pytest` directly against a scratch venv (at most two workers, one suite at a time):

```sh
TMPDIR="$HOME/.cache/etl-craft/tests/tmp-codex" pytest -q -n 2 tests/
```

The generator image carries its pinned dependencies for live checks without installing
packages into the host environment:

```sh
mkdir -p "$HOME/.cache/etl-craft/tests/tmp-codex/generator-logs"
docker run --rm --user "$(id -u):$(id -g)" --entrypoint python \
  -e TMPDIR="$HOME/.cache/etl-craft/tests/tmp-codex" \
  -v "$HOME/.cache/etl-craft/tests/tmp-codex:$HOME/.cache/etl-craft/tests/tmp-codex" \
  -v "$HOME/.cache/etl-craft/tests/tmp-codex/generator-logs:/app/logs" \
  -v "$(pwd)/tests:/app/tests:ro" \
  -v "$(pwd)/project:/app/project:ro" \
  -v "$(pwd)/reference:/app/reference:ro" \
  "support-insights-generator:$(uv run --no-project --with packaging python ci/pypi-version.py)" -m unittest discover -s tests
```

For the small live row checks, use unused fixture keys (this validation uses 9000–9002, beyond its random batches). Deliver once after random batch checks, then run each client with
an explicit run key and wait for that exact run to end SUCCESS. Replaying unchanged inputs
keeps PRS history unchanged, so the PRE_ODS check belongs to the delivery that first changes
those rows.

```sh
python3 - <<'PYTHON'
import csv, json
from pathlib import Path
inputs = json.loads(Path("tests/fixtures/generator-records.json").read_text())
inputs["setup_tables"] = [
    row["TARGET_SCHEMA_NAME"] + "." + row["TARGET_TABLE_NAME"]
    for row in csv.DictReader(open("project/config/tasks.csv"))
    if row["PIPELINE_CODE"] == "SI_SETUP"
]
Path(".state/prepared-inputs.json").write_text(json.dumps(inputs))
PYTHON
kubectl exec -i deploy/generator -- sh -c 'cat > /tmp/source_fixture.py' < tests/source_fixture.py
kubectl exec -i deploy/generator -- python /tmp/source_fixture.py \
  < .state/prepared-inputs.json > .state/oracle-inputs.json
# Run SI_CLIENT_ALPHA, SI_CLIENT_BETA and SI_CLIENT_GAMMA through the API.
# Wait for their exact run IDs before checking their targets.
kubectl port-forward service/trino 18080:8080 --address 127.0.0.1
```

In another terminal, the generator image can run the five live oracles with host networking:

```sh
docker run --rm --network host --entrypoint python \
  -e SI_TRINO_HOST=127.0.0.1 -e SI_TRINO_PORT=18080 \
  -e SI_ORACLE_INPUTS=/app/oracle-inputs.json \
  -v "$(pwd)/.state/oracle-inputs.json:/app/oracle-inputs.json:ro" \
  -v "$(pwd)/tests:/app/tests:ro" -v "$(pwd)/project:/app/project:ro" \
  "support-insights-generator:$(uv run --no-project --with packaging python ci/pypi-version.py)" \
  -m unittest discover -s tests -p test_pipeline_rows.py
```

For the duplicate-signal check, copy the delivered object's notification into a second
physical row using the INSERT-only `gamma_signal` principal before starting Gamma. Record
its exact `event_key` and `business_key` (9000) in a JSON file named by
`SI_DUPLICATE_EVENT`; run `tests/test_gamma_duplicate_signal.py` on the host with Trino's
client installed and kubectl access. This also checks the consumed key in the Engine DB.
Stop the temporary port-forward after checking. Full acceptance orchestration remains S8.F.

Every manifest is validated against the live API using `kubectl apply --dry-run=server`.
The retained generator status API now emits ISO timestamps after a run instead of failing
JSON serialization. No demo CI or runner is added here.

### Coverage checks

The read-only coverage checks prove matrix rows from the demo's own runs and config. They read
the API, the audit tables (their `aud_mirror` clone, or the Engine DB itself on a cloud platform), the
warehouse, and the pods through kubectl, and change nothing, so they run against PROD as well as the
disposable e2e deployment:

```sh
PATH="$PWD/.state/cli/venv/bin:$PATH" ETL_CRAFT_TOKEN=$(cat .state/host-token) \
  ETL_CRAFT_CLI="etl-craft --api http://localhost:8080 --project support_insights" \
  python3 ci/coverage_checks.py results
```

Each check writes `results/scenarios/<id>.json`, which `ci/manifest.py` adds to the release
manifest. `--check ID` runs one; `--since` bounds the runs judged (default: the last 24 hours).

### Run-control checks

`ci/operations_checks.py` starts, holds and stops runs, so it refuses PROD and needs
`--target disposable` (the e2e workflow runs it last). It uses SI_VIEWS, whose two views are
idempotent, and SI_DM, whose stored watermark makes extra runs safe, and resumes every pause it
makes:

- `s8h-task-hold`: a task paused with `--outcome SKIPPED` is SKIPPED in the next run while the
  other view task succeeds; after resume, the next run runs it.
- `s8h-cancellation`: stopping one SI_DM run while its task is held ends only that run, and the
  stored `ods_to_dm` watermark does not move.
- `s8h-run-parameters`: a `--param ods_to_dm.WATERMARK_START=...` override is recorded on its
  run, and the stored checkpoint still decides the window.
- `s8h-erasure`: the `erasure_resend` scenario delivers Alpha interaction 90035 and loads it.
  The check erases it from `lnd.client_alpha_cs_data.interaction_id`, resends it and loads again.
  It must be gone from every table the erasure covers (landing, PRS, CDC) after both steps. The
  entry stays active; the next check lifts it first. PRE_ODS and ODS build the business key with
  an expression, so erasure reports them as boundaries and the key stays there from the first
  delivery.

### Live operations on generated transactions

The live walkthrough uses the generated transactions fixture, an Alpha interaction reserved for
late publication, and a synthetic log canary. Deploy the project revision that includes the
fixtures, then create the transactions table with the setup task if bootstrap has already run.
Use the demo API address, kubeconfig and authorized operator credentials.

```sh
export KUBECONFIG="$PWD/.state/kubeconfig"
export PATH="$PWD/.state/cli/venv/bin:$PATH"
export ETL_CRAFT_TOKEN="$(cat .state/host-token)"
export ETL_CRAFT_CLI="etl-craft --api http://localhost:8080 --project support_insights --yes"
$ETL_CRAFT_CLI run --pipeline-code SI_SETUP --task-code setup_lnd_transactions --standalone \
  --reason 'S8.H create the generated transactions fixture'
python3 tests/run_group_b_data.py results \
  --check s8h-b-transactions-erasure --check s8h-b-task-hold \
  --check s8h-b-cancellation --check s8h-b-rename --check s8h-b-backfill \
  --check s8h-b-trigger --check s8h-b-recovery --check s8h-b-redact-erasure
python3 tests/run_group_b_data.py results \
  --check s8h-b-late-publication --check s8h-b-cancel-isolation \
  --check s8h-b-trigger-retry --check s8h-b-connector-redaction
# Recover failed runs whose handed-off trigger lost its agent (comma-separated run IDs).
S8H_HANDED_OFF_RUNS=60,102 python3 tests/run_group_b_data.py results \
  --check s8h-b-recover-handed-off
python3 tests/run_group_b_data.py results \
  --check s8h-b-paused-child-trigger --check s8h-b-drain-trigger
```

The erasure check registers both `DROP` and `ANONYMIZE` on generated customer IDs. The initial
erasure deletes existing matches. The replay must keep the anonymized transaction amount with
a NULL `customer_id`, drop the other transaction, and leave the control row present. The check
lifts its registrations after inspecting the replay. Register each independently written table
that carries an identifier.

The hold check resumes the fixture task after checking the held outcome. Cancellation requests
target one generated run ID. Rename restores the original task code after checking identity.
The backfill check uses one date and records the resulting run ID. The trigger check records
the generated parent and child runs and verifies the link in each direction. Recovery creates a
deliberate invalid generated key, corrects only that key, then requests recovery of the exact
run. The redaction check previews erasure of an unused generated key and checks the JSON result
and audit record for masking. Late publication delivers both versions of the same generated
Alpha interaction, then checks the active version in DM after each publication. Cancellation
isolation targets the generated transactions run while an unrelated Gamma run remains in its
event wait. Trigger retry checks the parent attempts and child identities. Connector redaction
resolves a generated value through the package and checks the stored attempt log for masking.

Handed-off recovery runs `reconcile --attest-ended` on SI_S8H_RECOVERY, repairs the generated
key once, recovers each listed run and checks that the trigger is not repeated. The paused-child
check pauses SI_S8H_TRANSACTIONS with DRAIN, admits SI_S8H_TRIGGER, and expects the trigger to
fail at once with the stored remedy; it then resumes the child and recovers the parent run as
the remedy says. The DRAIN check pauses SI_S8H_TRIGGER once its trigger attempt is claimed and
before the child is admitted. It counts a run only when the child started after the pause
returned, retrying up to three times. It expects the trigger to admit the child and succeed
while the run stays IN-PROGRESS, then resumes the pipeline and expects the run to end SUCCESS.

The [0.9.0a4 data operation evidence](docs/s8h/0.9.0a4/group-b-data-manifest.json) and
[canary rerun](docs/s8h/0.9.0a4/group-b-redaction-manifest.json) record the scenarios run against
the in-place upgrade. The initial canary was cancelled and then rerun on a Python-capable pool.

[Live data operation evidence](docs/s8h/0.9.0a2/group-b-data-manifest.json) and
[trigger evidence](docs/s8h/0.9.0a2/group-b-trigger-manifest.json) and
[recovery and redaction evidence](docs/s8h/0.9.0a2/group-b-recovery-manifest.json)
record these calls against the rebuilt 0.9.0a2 demo.

```sh
PATH="$PWD/.state/cli/venv/bin:$PATH" ETL_CRAFT_TOKEN=$(cat .state/host-token) \
  ETL_CRAFT_CLI="etl-craft --api http://localhost:8080 --project support_insights --yes" \
  python3 ci/operations_checks.py results --target disposable
```

The stopped SI_DM run stays in the history: a later `s8f-runs` reports it until `--since`
starts after it.

## Scenarios

Use the [workstation versions](#workstation-and-versions), the deployed PyPI version,
reference seeds and the generator image built from this checkout.
Run one client at a time on an idle demo. Pause random generation for that client while collecting
counts. The commands below use Gamma. Substitute `alpha` or `beta` in the script name for the
Mongo or Kafka client.

```sh
generate() { kubectl exec deploy/generator -- python "generators/client_${client}_data_generator.py" "$@"; }
client=gamma
generate --scenario reject_rating
generate --scenario valid --scenario report_transferred
generate --scenario all
# Wait for SI_CLIENT_GAMMA to complete the mixed batch before delivering the four follow-ups.
generate --scenario all:2
```

Choose any name in the table after `--scenario`. For replay, late_update, deletion and correction, first send the name,
wait for that client pipeline to succeed, then send the same name with `:2`. Use a freshly
bootstrapped demo for first-insert counts. Reusing the keys exercises replay and correction
against their existing history. Transport metadata (serials, Kafka offsets, MinIO events)
advances on each delivery. The fixture fixes the business values and contact times.

| Scenario | Native key | Expected effect for one client on a fresh demo |
| --- | ---: | --- |
| `valid` | 90000 | One ODS interaction, no flags |
| `incomplete_<field>` | 90001–90012 | One `missing_fields` INCOMPLETE per key, all twelve eligible for ODS |
| `reject_identity` | -90013 | Negative native ID, one `invalid_identity` REJECT |
| `reject_negative_duration` | 90014 | One `negative_duration` REJECT |
| `reject_rating` | 90015 | One `invalid_rating` REJECT. Gamma's UNKNOWN label also gets `missing_fields` |
| `multi_flag` | 90016 | Negative duration, bad rating and absent solution. Two REJECT flags plus one INCOMPLETE, one excluded key |
| `report_transferred` | 90017 | One `transferred` REPORT, one ODS interaction |
| `boundary_rating_min`, `boundary_rating_max` | 90018, 90019 | Normalized ratings 1 and 5, both admitted |
| `boundary_duration_zero` | 90020 | Zero handle and work times, admitted |
| `duplicate_in_batch` | 90021 | Two source records, one PRS version and one ODS key |
| `replay` | 90022 | Same values twice across runs, one PRS version, zero new ODS keys on replay |
| `late_update` | 90023 | January 1 contact arrives after January 2, two PRS versions, one ODS key |
| `deletion` | 90024 then 90026 | The next batch omits 90024. The client's PRE_ODS hard delete removes its staged row. Its incremental ODS history remains |
| `correction` | 90025 | Negative duration excludes the first version. The valid second version reaches ODS. The normal rules check ends the deleted stage row’s flag and reports at least one gone key |
| `steward_refresh` | 90000, 90025 | Resends valid source values with work time 35 seconds to exercise column protection |
| `load_reject` | 90027, 90028 | Non-numeric handle time on 90027 goes to the reject table. The valid companion loads at the 50% limit |
| `load_reject_over_limit` | 90029 | Separate single-row batch. The append fails and retains the reject. The `:2` delivery supplies the corrected duration |
| `reject_table_spike` | 90030–90034 | Separate batch of five keys, each with a negative duration (copies of one key would stage as one row). Each row gets `negative_duration`. For Beta, the `negative_spike` TABLE REJECT records `PASSED=N`, `OBSERVED=5 of 5`, fails `beta_rules`, and ODS is not loaded. Alpha and Gamma have no table rule and only exclude the key |
| `erasure_resend` | 90035 | Delivered twice, in its own batch. The `s8h-erasure` check erases the key between the deliveries, so the resend is never written to the tables erasure covers |


The twelve field suffixes, in key order, are `agent_id`, `interaction_date`, `support_area_id`,
`interaction_status`, `interaction_type`, `customer_type_id`, `handle_time`, `work_time`,
`first_contact_resolution`, `query_status`, `solution_type` and `customer_rating`. Alpha derives
work time by subtracting handle time from total time, so a missing handle time makes both NULL
and raises the same INCOMPLETE rule once. Gamma CSV uses an empty cell for NULL.

On the first mixed delivery per client expect **29 source rows, 28 distinct keys, one duplicate,
one load reject, five rule-excluded keys and 22 admitted keys**. The five include the initial correction. The four
follow-ups deliver one unchanged replay, one late update, one new replacement key and one
corrected key. The full source identifier prefixes each native key, e.g. `CLIENT_GAMMA-90015`.
The hand-written [fixture](tests/fixtures/scenarios.json) lists exact source values, flags and
per-key counts. Its ODS counts describe membership per distinct key in that case, not cumulative
insert counts across deliveries. [Offline assertions](tests/test_rejectable_generation.py)

Inspect `pre_ods.customer_support_stage` by `source_system_identifier`; its `row_id` is the key
in `AUD_BUSINESS_RULES_RESULTS`. Each rule name begins with the lower-case client name.
Use `ods.interactions` for the admitted keys and the [view reference queries](ci/acceptance.py) for
run counts. Stage replacement gives a correction a new row ID. On the follow-up run, the
negative-duration rule ends the flag for the deleted ID. Its `BUSINESS_RULE_<id>` task value
and log line report the number of gone keys.

**What each rule type does downstream.** Only `REJECT` row flags keep a key out of ODS. `INCOMPLETE`
and `REPORT` row flags are recorded and the key still loads. A key with several flags counts once:
the reconciliation check counts distinct REJECT keys. Beta also has two `TABLE` rules, which store
one result per rules run and never flag rows:

| Rule | Type | Checks | Outcome |
| --- | --- | --- | --- |
| `beta negative_spike` | REJECT, scoped to the batch | A batch of five or more Beta rows with over half negative durations | `PASSED=N` fails `beta_rules`; the ODS tasks do not start |
| `beta transferred_share` | REPORT, whole `ods.interactions` | Transferred Beta interactions above a quarter | `PASSED=N` is stored; the run continues |

Random traffic and every mixed delivery pass `negative_spike`; only `reject_table_spike` trips it.
Deliver it on its own, then see the result in the rules task's log (**Level → INFO**) and in
`AUD_BUSINESS_RULES_RESULTS` for that task run (`PASSED`, `OBSERVED`, `DETAIL`). The run fails
at `beta_rules`, and the next batch replaces the Beta stage slice and loads normally:

```sh
client=beta
generate --scenario reject_table_spike
```

In the UI open **Runs**, select that client run, then **Log** for ordered run events. Open the
rules task attempt and its log, and choose **Level → INFO** to see per-rule counts. Select
**ERROR** for failed task details. Valid REJECT flags are data outcomes of a successful check.

The three client appends set `REJECT_LIMIT=50%`. Random traffic generates numeric durations
or missing fields. On the mixed delivery, inspect `pre_ods.customer_support_stage__rejects`
by task run ID for key 90027, column `handle_time`, and reason `does not cast to bigint`.
Key 90027 never enters the stage, rules or ODS. `load_reject_over_limit` and
`reject_table_spike` run separately from `all`. Its one bad row exceeds the zero rows allowed in a single-row batch.
The delete already cleared the client's PRE_ODS slice. ODS keeps its previous rows.
Once the corrected delivery is in CDC, rerun the failed append together with its downstream
tasks. For Beta, use the failed run's ID:

```sh
etl-craft --api http://localhost:8080 --project support_insights run \
  --pipeline-code SI_CLIENT_BETA --run-id "$run_id" --task-code beta_cdc_to_preods \
  --rerun --with-downstream --reason 'Corrected duration is in CDC'
```

### Live browser actions and access

Use a Python environment containing etl-craft and Playwright with Chromium installed. From the
demo checkout, run the navigation and existing grant checks. The script reads the existing
local demo accounts from gitignored bootstrap files.

```sh
python tests/run_group_b_ui.py results --check navigation --check roles
# A trigger parent run with one child: follow its link to the child and back.
python tests/run_group_b_ui.py results --check trigger-link --trigger-run <PARENT_RUN_ID>
# Abort a held generated recovery run, and recover a repaired failed one, from the UI.
python tests/run_group_b_ui.py results --check cancel --check recover
# Bind CAN_RUN to a generated group; add and remove steward A; revoke and disable after.
python tests/run_group_b_ui.py results --check grant-inheritance
```

The cancel and recover checks need `ETL_CRAFT_CLI` and `ETL_CRAFT_TOKEN` as for the data
checks. Cancel admits an `SI_S8H_RECOVERY` run, pauses that pipeline with DRAIN so the run stays
in progress, submits Abort from the run's Actions menu and resumes the pipeline. Recover lets a
new run fail on the generated control key, runs the repair pipeline, submits Recover run and
reloads the original transaction rows. Neither touches Gamma.

To admit one generated transactions run through the browser and open its exact run and task
details, add `--check run`. The confirmation records the generated reason under the admin's
user account. The run records the controller's service account when it starts. The three
steward sessions each offer the four granted upload pipelines. They lack permission to run
the generated transactions pipeline or administer roles.

[Live browser evidence](docs/s8h/0.9.0a2/group-b-ui-manifest.json) and
[reviewed screenshots](docs/s8h/0.9.0a2/group-b-ui/screenshots/) cover these actions on 0.9.0a2.

On the 0.9.0a4 demo, the [identity and run checks](tests/run_group_b_identity.py) exercise the
saved HTTPS origin, compare the generated attempt log from the browser and API, check steward
refusal for an existing project, and preview the recovery action for a failed trigger.
They also check that Cancel is available on a waiting Gamma run and absent on the failed run.

Use an enrolled Dex test account and the canary run and attempt from
`s8h-b-connector-redaction`. Create a generated SANDBOX project with no steward grants for
the refusal check, then disable the project when the check is done. Supply the exact active
Gamma and failed trigger run IDs.

```sh
craft_admin() { etl-craft --api http://localhost:8080 --yes "$@"; }
craft_admin account add --name s8h-sso-test --role viewer --email sso-test@example.test --no-password
craft_admin project add --project "$fixture" --name 'S8.H access fixture' \
  --environment-type SANDBOX --allowed-auto-restarts NONE --reason 'S8.H cross-project refusal'
python tests/run_group_b_identity.py results --membership \
  --attempt "$canary_run" "$canary_attempt" --denied-project "$fixture" \
  --state-runs "$active_gamma" "$failed_trigger"
craft_admin project disable --project "$fixture" --reason 'S8.H clean up the generated project'
```

Register the Dex account once. The browser reads its password from the workstation bootstrap
state. [Browser action evidence](docs/s8h/0.9.0a4/group-b-ui-manifest.json) and
[SSO evidence](docs/s8h/0.9.0a4/group-b-identity-manifest.json) include the reviewed screenshots.
The membership check adds and removes a steward in a generated group with no grants and
disables the group afterward. [Membership evidence](docs/s8h/0.9.0a4/group-b-membership-manifest.json).

### Feature-to-scenario coverage matrix

[Group A live evidence on PyPI 0.9.0a2](docs/s8h/0.9.0a2/group-a-manifest.json)
records checks against the rebuilt PROD-profile cluster. The task-condition check
initially compared the config status `FAILED` directly with the graph edge label
`FAILURE`. Its [rerun](docs/s8h/0.9.0a2/group-a/s8h-task-conditions.json) checks
the same edges using the graph's label.

The matrix records the demonstration available in this repository. **open** means the
candidate still needs evidence. `s8h-*` rows are read-only [coverage checks](ci/coverage_checks.py) that run on PROD and on the
disposable e2e deployment; `s8f-*` rows are the disposable deployment's [acceptance checks](ci/acceptance.py). Rows a single
stack cannot show (other warehouses, both Engine DBs, upgrades, the endurance run, the release
gate) name the package item whose release evidence covers them. The source fixture is [scenarios.json](tests/fixtures/scenarios.json);
[generator and rule tests](tests/test_rejectable_generation.py) run offline.
The [package roadmap][road] defines the owners. The [published reference](https://github.com/etl-craft/etl-craft/tree/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/reference) describes the interfaces. Separate deployment and warehouse modes
need separate runs with their provider credentials.

| Feature | Owner | Fixture | Test or demo | Expected result | Evidence |
| --- | --- | --- | --- | --- | --- |
| Deterministic source deliveries | [S8.H][S8.H-item] | Source fixture | Generator wire tests | Exact keys, values and multiplicities in Mongo, XML and gzip CSV | Offline wire comparison |
| Required fields | [S6.D][S6.D-item] / [S8.H][S8.H-item] | Twelve incomplete cases per client | Rule predicate tests | One INCOMPLETE per key, ODS eligible | Offline predicates; live open |
| Invalid identities | [S6.D][S6.D-item] / [S8.H][S8.H-item] | reject_identity | Rule predicate tests | Negative native ID excluded | Offline predicates; live open |
| Negative durations | [S6.D][S6.D-item] / [S8.H][S8.H-item] | reject_negative_duration | Rule predicate tests | Negative handle or work time excluded | Offline predicates; live open |
| Invalid ratings | [S6.D][S6.D-item] / [S8.H][S8.H-item] | reject_rating | Rule predicate tests | Gamma unknown label gets REJECT and INCOMPLETE | Offline predicates; live open |
| Overlapping flags | [S8.F][S8.F-item] / [S8.H][S8.H-item] | multi_flag | Rule and count tests; [reconcile][accept] | Three flags exclude one key; reconciliation counts distinct REJECT keys | Offline predicates; live open |
| Reportable transfers | [S6.D][S6.D-item] / [S8.H][S8.H-item] | report_transferred | Rule predicate tests | REPORT preserves ODS eligibility | Offline predicates; live open |
| Rating and duration bounds | [S8.H][S8.H-item] | boundary cases | Rule predicate tests | Limits pass | Offline predicates; live open |
| Load rejects, Alpha | [S5.K][S5.K-item] | load_reject | [Managed append test][load-test] | Non-numeric duration goes to __rejects; no flag or ODS row | Offline DuckDB |
| Load rejects, Beta | [S5.K][S5.K-item] | load_reject | [Managed append test][load-test] | H:MM:SS or whole seconds load; malformed durations move from rule flags to __rejects; no flag or ODS row | Offline DuckDB |
| Load rejects, Gamma | [S5.K][S5.K-item] | load_reject | [Managed append test][load-test] | Non-numeric duration goes to __rejects; no flag or ODS row | Offline DuckDB |
| More bad rows than REJECT_LIMIT allows | [S8.H][S8.H-item] | load_reject_over_limit | [Failure and recovery test][load-test] | Delete commits; client PRE_ODS stays empty until recovery. Append preserves other slices and rejects, ODS stays unchanged, corrected rerun succeeds | Offline DuckDB |
| Merge deduplication | [S2.D][S2.D-item] | duplicate_in_batch | [reconcile][accept] | Two deliveries collapse to one active key | open for planted keys |
| SCD2 replay | [S5.O.1][road] | replay | [reconcile][accept] | Same business values create no new version | open |
| Late business time | [S7.X][S7.X-item] | late_update | [window][accept] | Second delivery updates once despite older contact time | open |
| Stage hard delete | [S2.D][S2.D-item] | deletion | Two client batches | Old stage key disappears while ODS retains it | open |
| Correction and flag retirement | [S6.D][S6.D-item] | correction | [Two normal deliveries][load-test] | Admitted correction; historical flag inactive and gone ≥ 1 | Offline DuckDB |
| Fact and metrics views | [S8.D][S8.D-item] | [project SQL](project/sql_scripts/) | [reference queries][accept] | View rows and per-run counts match independent queries | [view evidence](docs/s8d/); planted cases open |
| Local project deploy | [S8.C][S8.C-item] | [CI connector](ci/craft-connector.yml) | [scratch validation](ci/validate.sh) | Plan, deploy and validate one resolved PyPI release | [version contract](tests/test_ci_contract.py) |
| Atomic multi-partition reads | [S5.AH][S5.AH-item] | Beta Kafka offsets | [partitions][accept] | Only failed partitions retry; successful positions survive | open for candidate |
| Signal deduplication | [S5.AI][S5.AI-item] | Gamma object and ETag | [events][accept] | One delivery per object identity | [offline check](tests/test_gamma_duplicate_signal.py); live open |
| Agent recovery | [S3.D][S3.D-item] | Held Alpha attempt | [recovery][accept] | LOST attempt retries once | open for candidate |
| Rows a stopped run merged | [S8.F][S8.F-item] | Stopped Alpha run | [next run][accept] | The next run publishes them | open for candidate |
| Warehouse outage | [S8.F][S8.F-item] | Held Alpha and SI_DM attempts | [outage][accept] | Each row reaches the mart once with no operator action | open for candidate |
| Audit and run statistics views | [S7.BB][S7.BB-item] | [view configuration](project/config/tasks.csv) | [views][accept] | Visible outcomes reconcile by run | open for candidate |
| SI_DM publication | [S7.X][S7.X-item] | [window oracle](tests/test_dm_windows.py) | [window][accept] | Committed window publishes once across retry | open for candidate |
| Same-record stewardship | [S7.M][S7.M-item] | [scenario truth](tests/fixtures/scenarios.json) | [generator keys and corrections](tests/test_steward_scenarios.py) | CSV corrections match the six generated business keys | Offline DuckDB |
| Steward upload admission | [S7.M][S7.M-item] | [upload fixtures](tests/fixtures/steward/) | [format, size and permission checks](tests/test_steward_scenarios.py) | Invalid receipts and upload-free runs fail before landing | Offline SQLite and DuckDB |
| SCD1 protection and unlock | [S7.M][S7.M-item] | Business CSV and agent XLSX | [refresh checks](tests/test_steward_scenarios.py) | Changed cells retain their writer and lock through a refresh; explicit unlock restores the feed | Offline DuckDB; live XLSX after image rebuild |
| Steward corrections in SI_DM | [S7.X][S7.X-item] | [scenario truth](tests/fixtures/scenarios.json) | [SI_DM window checks](tests/test_dm_rows.py) | Exactly one version per correction in the next window and none in the following window | Live Trino |
| Reference seeds | [S7.S][S7.S-item] | [legacy reference](reference/legacy-sql/) | [seed comparison](tests/test_reference_seeds.py) | All four DS seeds match original identities and values | Offline comparison |
| Iceberg maintenance | [S6.A][S6.A-item] | [task config](project/config/task_parameters.csv) | [maintenance contract](tests/test_maintenance_contract.py) | Drained maintenance uses declared retention floors | snapshot-age proof open |
| Run selection | [S3.C][S3.C-item] | Live demo | Coverage check | An explicit run key selects exactly one run | `s8h-run-selection` |
| Task supervision | [S2.B][S2.B-item] | open | open | A stop signal ends the intended child | open |
| Engine DB transactions | [S2.C][S2.C-item] | Package | Package evidence | A failed operation rolls back on SQLite and PostgreSQL | [SQLite transaction tests](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/tests/integration/engine/test_sqlite_transactions.py) and [cross-dialect transition tests](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/tests/integration/engine/test_transitions.py). Candidate results pending: S2.C. |
| Actor attribution | [S3.I][S3.I-item] | open | open | Unaudited writes are refused | open |
| Atomic endings | [S3.F][S3.F-item] | open | open | Status, consumption and offsets commit together | open |
| Canonical hashes and rehash | [S3.G.1][road] | open | open | Typed NULL and timestamp inputs hash consistently | open |
| CREATE_TABLE | [S2.D][S2.D-item] | open | open | Table is created only under its declared action | open |
| SETUP_TABLE | [S7.BK][S7.BK-item] | Live demo | Coverage check | A missing target is built from its declared columns | `s8h-setup-columns` |
| APPEND_TABLE | [S3.G.7][road] | Live demo | Coverage check | Retry retains only one committed batch | `s8h-sql-actions`; retry case open |
| OVERWRITE_TABLE | [S3.G.3][road] | Live demo | Coverage check | A failed replacement preserves the old target | `s8h-sql-actions`; failed-replacement case open |
| SCD1_MERGE | [S5.O.1][road] | Live demo | Coverage check | One current row per business key | `s8h-merge-keys` |
| DROP_TABLE | [S2.D][S2.D-item] | open | open | Only the declared target is dropped | open |
| DELETE_ROWS soft deletion | [S2.D][S2.D-item] | Live demo | Coverage check | The active target version is marked deleted | `s8h-sql-actions`; deleted-version case open |
| Empty replacements | [S7.V][S7.V-item] | open | open | An empty batch requires the declared permission | open |
| SQL_SCRIPT | [S5.X][S5.X-item] | open | open | Every statement has an audit record | open |
| Schema evolution | [S3.G.4][road] | open | open | Allowed columns are added without losing existing rows | open |
| Warehouse table format | [S3.G.6][road] | open | open | One format applies to all writes to a target | open |
| Reserved ROW_ID allocation | [S7.AY][S7.AY-item] | open | open | Concurrent tasks get disjoint row IDs | open |
| Python task contracts | [S7.AD][S7.AD-item] | Live demo | Coverage check | Utility and ingestion results satisfy their respective contracts | `s8h-python-offsets`; utility contract open |
| Schedules and catch-up | [S4.C][S4.C-item] | Live demo | Coverage check | Local schedule creates one run per intended tick | `s8h-schedules`; catch-up open |
| Business calendars | [S7.T][S7.T-item] | open | open | Holidays and weekends follow the project calendar | open |
| Task conditions | [S7.BA][S7.BA-item] | Live demo | Coverage check | Each task records the decision from its configured predecessors | `s8h-task-conditions` |
| Cross-project conditions | [S7.BE][S7.BE-item] | open | open | Only authorized project references can satisfy the condition | open |
| File waits | [S5.M][S5.M-item] | Disposable demo | Acceptance check | One settled delivery releases a wait without taking an agent slot | `s8f-events` |
| Repair consumption | [S3.E][S3.E-item] | open | open | A repaired upstream revision is consumed only when enabled | open |
| Backfills | [S7.X][S7.X-item] | Generated transactions and disposable demo | [Live backfill](tests/run_group_b_data.py) and [window][accept] | One dated generated run succeeds. The older delivered Alpha version becomes the only active DM version after publication. | `s8h-b-backfill`; [`s8h-b-late-publication`](docs/s8h/0.9.0a4/group-b-data/s8h-b-late-publication.json) |
| Retry classification | [S5.W][S5.W-item] | open | open | Transient failures retry; permanent failures retain their cause | open |
| Task and pipeline cancellation | [S5.D][S5.D-item] | Generated transactions | [Live cancellation](tests/run_group_b_data.py) | The selected generated run ends CANCELLED while the unrelated Gamma run stays active | `s8h-b-cancellation`; [`s8h-b-cancel-isolation`](docs/s8h/0.9.0a4/group-b-data/s8h-b-cancel-isolation.json) |
| Explain and status | [S4.F][S4.F-item] | open | open | The waiting run reports its unmet condition | open |
| CLI/API/UI action parity | [S5.AA][S5.AA-item] | open | open | The same actor receives the same decision and one audit entry | open |
| CLI JSON and exit codes | [S4.A][S4.A-item] | Live demo | Coverage check | Output fields and error classes match the published contracts | `s8h-cli-contracts` |
| REST bearer authentication | [S4.G][S4.G-item] | Live demo | Coverage check | Invalid credentials fail before the operation | `s8h-bearer` |
| Local pool | [S5.B][S5.B-item] | open | open | Admitted children fit the local slot budget | open |
| Queue agent fencing | [S5.C][S5.C-item] | Disposable demo | Acceptance check | An expired claim cannot commit results | `s8f-recovery` |
| Slot limits and priorities | [S5.E][S5.E-item] | Disposable demo | Acceptance check | Eligible work respects capacity and priority | `s8f-window`; priority order open |
| Connection budgets | [S5.H][S5.H-item] | open | open | Concurrent processes stay within reservations | open |
| Deployment profiles | [S5.T][S5.T-item] | Live demo | Coverage check | Local and queued deployments expose their actual capacity | `s8h-agents` |
| Bundle pinning | [S5.F][S5.F-item] | Live demo | Coverage check | Retry reads the project revision bound at admission | `s8h-bundles`; retry case open |
| Multiple projects | [S5.G][S5.G-item] | open | open | One project's actors cannot read another project's run data | open |
| SQL watermarks | [S5.L][S5.L-item] | Live demo | Run-control check | Only successful attempts advance their typed offset | `s8h-cancellation` |
| Source definitions and lineage | [S5.N][S5.N-item] | Disposable demo | Acceptance check | Catalog edges match source-to-target columns | `s8f-catalog` |
| Catalog gaps | [S5.P][S5.P-item] | open | open | Missing documentation and lineage identify the affected object | open |
| Configuration files and export | [S7.AF][S7.AF-item] | Live demo | Coverage check | Deploy merges rows by key and export retains their identity | `s8h-config-history`; export open |
| Config history | [S7.Z][S7.Z-item] | Live demo | Coverage check | Actor and typed before/after values survive a permitted edit | `s8h-config-history`; before/after values open |
| Project migrations | [S7.AG][S7.AG-item] | open | open | Each project applies only its own scripts once | open |
| SCD human overwrite protection | [S7.AM][S7.AM-item] | open | open | Machine updates preserve locked human values across warehouses | open |
| Standing task holds | [S7.AB][S7.AB-item] | Generated transactions | [Live hold and resume](tests/run_group_b_data.py) | A held task is SKIPPED. A new run after resume completes. | `s8h-b-task-hold` |
| Scoped operator controls | [S5.Q][S5.Q-item] | open | open | A task-scoped mark affects the selected task | open |
| Run parameters | [S5.Q.4][road] | Live demo | Run-control check | The bound parameter values appear on the run | `s8h-run-parameters` |
| Team-owned config | [S5.V][S5.V-item] | open | open | User-maintained tables remain available without package guards | open |
| Tags and filters | [S5.AB][S5.AB-item] | Live demo | Coverage check | A tag selects the same pipelines across interfaces | `s8h-tags`; UI filter open |
| Pipeline triggers | [S5.AC][S5.AC-item] | Generated transactions | [Live trigger](tests/run_group_b_data.py) and [UI link check](tests/run_group_b_ui.py) | WAIT completes after one linked child succeeds; a failed child is retried once with the same child; the UI opens the exact child and returns to its parent | `s8h-b-trigger`; on 0.9.0a5 [retry and child link](docs/s8h/0.9.0a5/group-b-triggers-manifest.json) passed: two trigger attempts, one child, [reviewed screenshots](docs/s8h/0.9.0a5/group-b-triggers/screenshots/). On 0.9.0a6 [a DRAIN pause during a trigger and a paused child](docs/s8h/0.9.0a6/group-b-triggers-manifest.json) passed: the drained trigger admitted its child and succeeded (run 195, child 196), with the run held IN-PROGRESS until resume; a trigger whose child was paused failed after 12 s with the stored unpause remedy and recovered to SUCCESS after resume (run 186) |
| Role and group grants | [S5.AD][S5.AD-item] | Three existing stewards | [Live grant matrix](tests/run_group_b_ui.py) | Each steward gets the four configured upload pipelines and cannot start the generated pipeline or administer roles | `s8h-b-ui-*`; [add and remove membership](docs/s8h/0.9.0a4/group-b-membership/s8h-b-ui-group-membership.json). On 0.9.0a5 [effective grant inheritance](docs/s8h/0.9.0a5/group-b-grants-manifest.json) passed: CAN_RUN bound to a generated group reached steward A only while a member, in `access explain` and the steward's own Run now ([screenshots](docs/s8h/0.9.0a5/group-b-grants/screenshots/)); the binding was revoked and the group disabled. |
| SSO and identity | [S7.B][S7.B-item] | Enrolled Dex test account | [Playwright sign-in](tests/run_group_b_identity.py) | The saved HTTPS origin signs in the enrolled viewer without a local password | [`s8h-b-ui-sso`](docs/s8h/0.9.0a4/group-b-identity/s8h-b-ui-sso.json); group role inheritance remains open |
| Gateway replicas | [S5.AE][S5.AE-item] | open | open | A second UI replica accepts the existing session | open |
| Controller leadership | [S4.B][S4.B-item] | open | open | An eligible controller resumes after leader loss | open |
| Fan-out | [S5.AK][S5.AK-item] | Disposable demo | Acceptance check | A failed item retries independently | `s8f-partitions` |
| Managed PostgreSQL access | [S5.I][S5.I-item] | open | open | Tokens and TLS are required for the managed connection | open |
| Log storage and download | [S6.B][S6.B-item] | Live demo | Coverage check | Attempt log bytes remain attributable to their run | `s8h-logs` |
| Run Log and task Level filter | [S7.BG][S7.BG-item] | open | open | The run timeline and filtered task lines preserve ordering | open |
| Catalog rebuild | [S6.C][S6.C-item] | Disposable demo | Acceptance check | Incremental build publishes updated pages | `s8f-catalog` |
| Audit cloning | [S6.E][S6.E-item] | Live demo | Coverage check | The mirror recovers the exact committed version | `s8h-mirror` |
| Operational metrics | [S6.F][S6.F-item] | open | open | Agent pressure and queue depth match the observed workload | open |
| Backup and restore | [S6.G][S6.G-item] | open | open | Restored engine history and offsets resume safely | open |
| Published catalog | [S7.K][S7.K-item] | open | open | Hosted catalog pages use the configured organizational URL | open |
| Project access | [S7.Y][S7.Y-item] | open | open | Unauthorized catalog or pipeline access is refused | open |
| Refresh and validation | [S7.AA][S7.AA-item] | open | open | A failed refresh records its finding against the selected project | open |
| Table business rules | [S7.AC][S7.AC-item] | reject_table_spike; `beta transferred_share` | [Table rule test](tests/test_rejectable_generation.py) | REPORT preserves observations and REJECT stops downstream work | Offline DuckDB; live open |
| Offline pipeline samples | [S7.AE][S7.AE-item] | open | open | Expected rows are checked before deploy | open |
| Identity-preserving renames | [S7.AH][S7.AH-item] | Generated transactions | [Live rename](tests/run_group_b_data.py) | The remote CLI renames the generated task and restores its name while preserving task and pipeline identity | [`s8h-b-rename`](docs/s8h/0.9.0a4/group-b-data/s8h-b-rename.json) |
| Schema drift checker | [S7.AK][S7.AK-item] | open | open | A type mismatch names the table, column and remedy | open |
| Redaction | [S7.C][S7.C-item] | Generated erasure key and connector canary | [Live masking](tests/run_group_b_data.py) | The CLI result and audit omit the raw key, and the stored log masks the resolved canary | `s8h-b-redact-erasure`; [`s8h-b-connector-redaction`](docs/s8h/0.9.0a4/group-b-redaction/s8h-b-connector-redaction.json) |
| Alert channels | [S7.D][S7.D-item] | Disposable demo | Acceptance check | Failure and SLA alerts reach the configured recipient | `s8f-recovery`; SLA alert open |
| Secret providers | [S7.E][S7.E-item] | open | open | Each configured provider resolves only the declared secret names | open |
| Packaging and role images | [S7.F][S7.F-item] | Live demo | Coverage check | Each deployed role runs the resolved package version | `s8h-images` |
| Upgrade compatibility | [S7.G][S7.G-item] | Package | Package evidence | An upgrade preserves stored config and history | [Compatibility policy](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/docs/reference/compatibility.md). Supported-version candidate migration results pending: S7.G. |
| Warehouse providers | [S7.H][S7.H-item] | Package | Package evidence | Each supported provider passes its own credentialed run | [Warehouse demo definitions](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/.github/workflows/ci.yml) and [release evidence requirements](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/release/README.md). Candidate wheel-demo and credentialed Snowflake and Databricks results pending: S7.H. |
| Endurance | [S7.I][S7.I-item] | Package | Package evidence | Committed work survives the full candidate soak | One-week candidate soak, workload totals and recovery checks pending: S7.I. |
| Native catalog | [S7.AP][S7.AP-item] | open | open | A catalog table opens with its documented columns and dependencies | open |
| Run identifiers | [S7.AQ][S7.AQ-item] | Live demo | Coverage check | CLI and UI identify the same run | `s8h-run-selection` |
| Restart and recover | [S7.AR][S7.AR-item] | Generated transactions and disposable demo | [Live recovery](tests/run_group_b_data.py) and [recovery][accept] | Recovery resumes the selected failed run and preserves the completed trigger, from the CLI and the UI | [`s8h-b-recovery`](docs/s8h/0.9.0a4/group-b-data/s8h-b-recovery.json); on 0.9.0a5 [UI Recover run](docs/s8h/0.9.0a5/group-b-controls-manifest.json) passed on run 108. Earlier run 102 could not be recovered: its handed-off trigger attempt had no exit evidence (etl-craft#606). On 0.9.0a6 [runs 60 and 102 recovered](docs/s8h/0.9.0a6/group-b-triggers-manifest.json) after `reconcile --attest-ended` recorded both exits ([output](docs/s8h/0.9.0a6/group-b-triggers/reconcile-attest-ended.txt)), and UI Recover run passed on fresh run 197, whose trigger exit the agent observed ([screenshot](docs/s8h/0.9.0a6/group-b-triggers/screenshots/recover-run.png)). |
| Dashboard navigation | [S7.AS][S7.AS-item] | Live demo | [Playwright project navigation](tests/run_group_b_ui.py) | Select Support Insights from Projects and open its Monitor | `s8h-b-ui-navigation` |
| Available actions | [S7.AU][S7.AU-item] | Generated transactions and existing stewards | [Playwright action checks](tests/run_group_b_ui.py) | Admin can admit a run. Stewards cannot use Run now or create roles. | `s8h-b-ui-run` and [state checks](docs/s8h/0.9.0a4/group-b-ui/s8h-b-ui-state-actions.json). The waiting run offers Cancel, and the failed trigger shows its recovery preview. On 0.9.0a5 [Abort and Recover run were submitted](docs/s8h/0.9.0a5/group-b-controls-manifest.json): run 101 ended CANCELLED (control 4), run 108 recovered to SUCCESS (control 5), with [reviewed screenshots](docs/s8h/0.9.0a5/group-b-controls/screenshots/). |
| Project selection | [S7.AV][S7.AV-item] | Live demo | [Playwright project navigation](tests/run_group_b_ui.py) | Selecting Support Insights scopes project navigation | `s8h-b-ui-navigation`; [cross-project refusal](docs/s8h/0.9.0a4/group-b-ui/s8h-b-ui-cross-project.json). Invalid project selection remains open. |
| Pipeline/run/task details | [S7.AX][S7.AX-item] | Generated transactions | [Playwright run selection](tests/run_group_b_ui.py) | The browser opens the returned run and its generated task details | `s8h-b-ui-run`; [UI and API log comparison](docs/s8h/0.9.0a4/group-b-ui/s8h-b-ui-attempt-log.json) |
| Personal-data erasure | [S7.U][S7.U-item] | Generated transactions | [Live DROP and ANONYMIZE](tests/run_group_b_data.py) | Replay drops the DROP row, masks the ANONYMIZE identifier, and preserves the control row | `s8h-b-transactions-erasure` |
| Lineage re-parse | [S7.AZ][S7.AZ-item] | open | open | Re-parsing updates lineage without initiating a run | open |
| Incident handoff | [S7.BC][S7.BC-item] | open | open | Incident details identify the failed attempt and remedy | open |
| Scoped catalog reads | [S7.BF][S7.BF-item] | open | open | Authorization filters both object pages and lineage traversal | open |
| Queue aging | [S7.BH][S7.BH-item] | open | open | Waiting eligible tasks gain effective priority | open |
| Run statistics in alerts | [S7.BI][S7.BI-item] | open | open | Notifications include the statistics for the triggering run | open |
| Table and column descriptions | [S7.BJ][S7.BJ-item] | open | open | Configured descriptions appear on their catalog pages | open |
| Inactive writers | [S7.BL][S7.BL-item] | open | open | Inactive writers do not contribute to a deployed contract | open |
| Generic ANSI dialect | [S7.Q][S7.Q-item] | Package | Package evidence | Unsupported warehouse operations fail with a specific remedy | Managed action and unsupported-action refusal results pending: S7.Q. |
| Candidate manifest | [S8.G][S8.G-item] | Package | Package evidence | Release gate rejects missing per-scenario evidence | [Pinned example manifest contract](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/release/example.toml) and [release-gate regressions](https://github.com/etl-craft/etl-craft/blob/c58e6305ce3ded7f8f750c44e422c82a092f8c8d/tests/unit/test_release_gate.py). Candidate gate result pending: S8.G. |

[load-test]: tests/test_load_rejects.py
[road]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#progress
[accept]: ci/acceptance.py
[S2.B-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s2b-signals-and-the-task-process
[S2.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s2c-real-transactions-on-sqlite
[S2.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s2d-sql-action-guards
[S3.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s3c-every-operation-names-its-run
[S3.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s3d-leases-and-reconciliation
[S3.E-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s3e-recorded-gate-decisions-and-repairs
[S3.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s3f-atomic-endings
[S3.I-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s3i-every-action-names-who-did-it-only-etl-craft-writes-the-engine-db
[S4.A-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s4a-the-service-layer
[S4.B-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s4b-etl-craft-server
[S4.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s4c-schedules-time-zones-and-catch-up
[S4.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s4f-status-explain-json-and-exit-codes
[S4.G-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s4g-the-http-api
[S5.AA-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5aa-one-source-for-every-action
[S5.AB-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ab-pipeline-tags-and-filters
[S5.AC-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ac-pipeline-trigger-tasks
[S5.AD-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ad-pipeline-permission-groups
[S5.AE-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ae-one-gateway-the-controller-ui-and-agent-roles
[S5.AH-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ah-partitioned-offsets-for-streams
[S5.AI-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ai-event-waits-on-signal-rows
[S5.AK-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5ak-item-fan-out-inside-python-tasks
[S5.B-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5b-the-local-provider
[S5.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5c-the-postgresql-queue-and-the-agent
[S5.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5d-cancellation-across-the-cluster
[S5.E-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5e-slots-limits-and-priorities
[S5.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5f-pinned-project-bundles
[S5.G-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5g-projects-in-one-engine-db
[S5.H-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5h-the-engine-db-connection-budget
[S5.I-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5i-managed-postgresql-on-snowflake-and-databricks
[S5.K-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5k-row-level-rejects
[S5.L-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5l-watermarks-for-sql-tasks
[S5.M-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5m-event-waits
[S5.N-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5n-source-definitions-and-schema-aware-lineage
[S5.P-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5p-project-documentation-gap-ui
[S5.Q-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5q-scoped-operator-controls
[S5.T-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5t-resource-discovery-and-deployment-profiles
[S5.V-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5v-team-owned-config-tables
[S5.W-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5w-retry-only-what-can-succeed
[S5.X-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s5x-unmanaged-sql-tasks
[S6.A-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6a-retention
[S6.B-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6b-logs-outside-the-engine-db
[S6.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6c-catalog-at-scale
[S6.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6d-business-rules-that-dont-re-check-everything-b52
[S6.E-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6e-cloning-that-keeps-up-w14
[S6.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6f-metrics
[S6.G-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s6g-backup-restore-upgrade-and-the-load-benchmark
[S7.AA-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7aa-pipeline-refresh
[S7.AB-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ab-standing-task-controls
[S7.AC-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ac-table-level-business-rules
[S7.AD-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ad-python-script-kinds
[S7.AE-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ae-pipeline-samples
[S7.AF-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7af-config-files-are-helpers
[S7.AG-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ag-project-migrations-stay-in-their-project
[S7.AH-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ah-renames-keep-identity
[S7.AK-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ak-schema-checker
[S7.AM-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7am-protection-on-every-warehouse
[S7.AP-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ap-native-catalog
[S7.AQ-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7aq-readable-run-identifiers
[S7.AR-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ar-restarting-pipelines
[S7.AS-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7as-project-dashboard-and-navigation
[S7.AU-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7au-available-actions-on-every-page
[S7.AV-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7av-no-implicit-project
[S7.AX-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ax-pipeline-run-and-task-views
[S7.AY-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ay-row_ids-derived-from-the-task-run
[S7.AZ-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7az-re-parse-not-refresh
[S7.B-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7b-users-roles-and-identities-w10
[S7.BA-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7ba-run-conditions-on-task-and-pipeline-rows
[S7.BB-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bb-run-monitoring
[S7.BC-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bc-incident-handoff
[S7.BE-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7be-cross-project-condition-safety
[S7.BF-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bf-scoped-catalog-reads
[S7.BG-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bg-operator-workspaces
[S7.BH-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bh-queue-aging
[S7.BI-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bi-run-statistics-in-alerts
[S7.BJ-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bj-table-and-column-documentation
[S7.BK-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bk-setup_table-from-the-table-contract
[S7.BL-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7bl-inactive-writers-and-the-contract-comparison
[S7.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7c-redaction-w13-b49
[S7.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7d-alert-channels
[S7.E-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7e-secrets-providers
[S7.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7f-packaging-and-deployment
[S7.G-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7g-compatibility-policy
[S7.H-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7h-cloud-acceptance
[S7.I-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7i-the-endurance-run
[S7.K-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7k-hosting-the-metadata-generated-catalog-documentation
[S7.M-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7m-stewardship-uploads
[S7.Q-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7q-a-generic-ansi-sql-warehouse
[S7.S-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7s-seed-tables
[S7.T-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7t-business-calendars
[S7.U-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7u-personal-data-erasure
[S7.V-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7v-empty-replacements
[S7.X-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7x-bounded-timestamp-windows-and-the-single-offset-store
[S7.Y-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7y-command-managed-pipeline-access
[S7.Z-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s7z-environments-governance-and-admin-managed-projects
[S8.C-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s8c-configuration-through-ci
[S8.D-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s8d-views
[S8.F-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s8f-acceptance-checks
[S8.G-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s8g-the-release-gate
[S8.H-item]: https://github.com/etl-craft/etl-craft/blob/0fe7a2930895f3d39a89f4ece4cef29d77fffd76/docs/development/road-to-1.0.0.md#s8h-messy-sources

## Views

`SI_VIEWS` creates the two reporting views with `CREATE_VIEW` tasks. It has no schedule: run it once
after the first cloning cycle has created the mirror tables, and again after changing a view's SELECT
(run `deploy` first to publish the bundle and refresh the pipelines).

```sh
etl-craft --api http://localhost:8080 --project support_insights clone   # admin
etl-craft --api http://localhost:8080 --project support_insights run --pipeline-code SI_VIEWS --reason 'Publish reporting views'
```

- **`vw.customer_support_fact_view`** reads `dm.customer_support_fact`: `ACTIVE_FLAG = 'Y'` replaces
  `is_active` and the date range, and `DELETE_FLAG = 'N'` hides retired keys. After the legacy columns it
  shows the source ODS run and task (`source_pipeline_run_id`, `source_task_run_id`), kept apart from the
  SI_DM run that published the version (`dm_pipeline_run_id`, `dm_task_run_id`), the steward and upload
  that corrected the row (`upload_id`, `steward`, `upload_file_name`, from ODS and the mirrored
  `AUD_UPLOADS`), the last committed SI_DM window (`committed_window_end`, the latest successful
  `ods_to_dm` task run's `watermark_to`) and `freshness_seconds` since it. Keys with an active REJECT
  business-rule result for their originating pipeline run in the mirrored
  `AUD_BUSINESS_RULES_RESULTS` are excluded.
- **`vw.data_metrics_view`** returns (`dag_run_id`, `source_name`, `run_start_date`,
  `batch_count`, `insert_count`, `update_count`, `duplicate_count`, `load_reject_count`, `valid_count`, `data_quality_score`,
  `run_duration_sec`) over the audit tables in `aud_mirror`, one row per successful
  client run. `batch_count` is the ingestion task's `SOURCE_COUNT`; `insert_count` counts new keys
  (`INSERT_COUNT - UPDATE_COUNT`) and `update_count` closed versions of the `lnd_to_prs` task;
  `duplicate_count` is that task's. SI_DM is never a fourth source.
  For each successful client run, `valid_count` is the audited `INSERT_COUNT` of the
  successful PRE_ODS append attempt minus that run's distinct mirrored business-rule
  REJECT keys. INCOMPLETE and REPORT stay valid. `load_reject_count` sums audited
  `REJECT_COUNT` from successful ingestion-to-PRE_ODS load attempts. `checked_count`
  is the audited PRE_ODS row count plus `load_reject_count`. The validity percentage
  (`data_quality_score`) is 100 times `valid_count` divided by `checked_count`, or NULL
  when `checked_count` is zero. Dedupe removals appear only in `duplicate_count`.
  The audit counts preserve run history when PRE_ODS is replaced or load rejects expire.
- **Cloning** copies the audit tables in `Cloning.Scope` into `aud_mirror` once a day, and the checks
  run `etl-craft clone` first. Wait for it to finish before checking the views, so they can see the
  corresponding pipeline, task attempt and rule records. It is off on Snowflake and Databricks, where
  `aud_mirror` holds views on what the platform shares.

In the UI, open **Pipelines**, select **SI_VIEWS**, and open the exact run ID printed by
the command. Verify both CREATE_VIEW tasks ended successfully. In **Catalog**, look up
`vw.customer_support_fact_view` and `vw.data_metrics_view` and open each view's column list.
Trino's Iceberg connector requires the committed window column to use `timestamp(6)`.

The view reference checks live in `tests/test_views.py`, in the S8.F acceptance suite.
Use the Trino port-forward from [Local checks](#local-checks) and set `SI_TRINO_PORT=18080` when running it.
The live checks need completed client and SI_DM runs, mirrored audit, a rejected new key,
and a published steward correction. For the replacement case, set `SI_VIEW_RUNS` to the
JSON captured from the first run before loading the second. The fixture records the direct
`stage_validity` result and the first run's complete metrics row under `first.view`, along with
`second_run_id`. The synthetic audit case exercises failed attempts, non-REJECT rules and
load rejects with the package development environment's DuckDB extra.

## Source bounds and batches

Each client issues interaction IDs from its own growing sequence, from 100,001 upward, like a
real source system: an ID is never reused, so every batch brings new interactions. One input in
four revises a record among the 5,000 most recently issued, as agents update open tickets. Records
from before the sequence (IDs 1–10,000) remain as history. A batch holds at most 1,000 input
rows and batches can be generated at will; named deterministic cases and truth fixtures remain S8.H. The UI's random input range
is 100–1,000. Run one batch per client at a time. Alpha's load reads up to 5,000 documents a run, more than the loops write in
15 minutes, so a backlog left by a pause or an outage drains within the hour.

```sh
kubectl exec deploy/generator -- python generators/client_alpha_data_generator.py 1000
kubectl exec deploy/generator -- python generators/client_beta_data_generator.py 1000
kubectl exec deploy/generator -- python generators/client_gamma_data_generator.py 1000
```

For steady traffic, start each client's loop instead. The generator records which loops are
started on its volume, so a pod restart (a rollout, a laptop reboot) resumes them; a stopped
loop stays stopped. Start or stop one from [the generators page](http://generator.localhost:8080),
or from the command line:

```sh
for client in alpha beta gamma; do
  kubectl exec deploy/generator -- python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:1212/toggle?script=client_${client}_data_generator&action=start').read().decode())"
done
kubectl exec deploy/generator -- python -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:1212/status').read().decode())"
```

Use `action=stop` to stop a loop.

Kafka mounts its PVC directly at `/var/lib/kafka/data` (the image declares a volume there)
and keeps broker logs in its `broker/` subdirectory. It uses Recreate so two broker instances never share it. A replacement-pod check preserves
the topic identity and end offsets.

MongoDB has a two-day TTL on generated documents. Kafka is KRaft with four topic partitions and automatic topic creation disabled,
one-day retention and `retention.bytes=268435456` per partition. Gamma objects expire after
two days. Project attempt logs retain two days through the existing retention configuration.
Trino's snapshot and orphan minimum retention is one day. The stewardship and maintenance
slice will add the nightly table operations. Budget 50 GB of disk for the local installation and watch actual usage below.

Gamma's `.csv.gz` object-created notification reaches the existing generator HTTP process.
Trino is internal-only and trusts cluster usernames. File ACLs restrict the webhook's
`gamma_signal` principal to INSERT access to `lnd.gamma_object_events`; it cannot
read or mutate lake tables otherwise. The signal stores object key, ETag, size, event time and
an `event_key` encoding the object key/ETag pair as JSON. A new ETag is a new delivery.
SQLite receipts suppress ordinary replays. A crash after Trino commits but before SQLite
commits may repeat a physical row; physical uniqueness is deliberately not required.
[The event query](infra/bootstrap/gamma-events.sql) groups each version to one result row.
An injected duplicate was checked locally: two physical rows grouped to one delivery.
Gamma uses `EVENT_KEY_COLUMN=event_key` and reads the object key from `task.event_rows`.

After inserting a duplicate notification for the same object key/ETag and running Gamma,
the live `tests/test_gamma_duplicate_signal.py` check asserts that the object loads once and one key is
recorded in `AUD_EVENT_KEYS` for the event task. S8.F/H extend this to a new ETag and the full acceptance matrix.
Package probes already confirm identical rows deduplicate to one recorded key without GROUP BY;
conflicting payloads fail naming the key, expected single payload and remedy.

The `aud_mirror.aud_uploads` source contract includes the mirrored upload identifier, account
and file name used by the fact view. The `ds.sources` reference contract and current pipeline-audit
full-refresh columns are declared too, so the views can be traced in an offline catalog build.
`info.data_dictionary` has an explicit source schema for its reference loads. The seven Python
ingestion tasks declare their real MongoDB, Kafka, object-store or accepted-upload source and
field mappings with `LINEAGE_SOURCE`/`LINEAGE_COLUMNS`; these are documentation, not engine-verified
Python lineage. Alerts, validation tasks and unmanaged maintenance SQL have no data lineage.

## SI_DM window checks

SI_DM is independent of client freshness: `0 */6 * * *` UTC, with a bounded timestamp
cursor over the three existing client writers. Deploy the new project/config and publish its
bundle through the bootstrap admin, then run the SI_SETUP task
`setup_dm_customer_support_fact` once under an explicit run key. Run SI_DM with `--init-only`
and an explicit run key; inspect that exact run ID. Existing setup/history is preserved.
SI_STEWARD_BUSINESS is included in the writer fence list.

The DM input JSON extends the captured generator manifest with `source_runs`, mapping each
client to `source_pipeline_run_id` and `source_task_run_id` (its exact `*_prs_to_cdc` task-run
ID from that client's status JSON). The test compares those known provenance values too;
it never selects a run by recency.

For controlled checks, keep schedules disabled as during bootstrap and let active source
writers settle. After the matching DM window succeeds, compare generator inputs and seed
names independently:

```sh
SI_DM_INPUTS="$PWD/.state/dm-inputs.json" SI_TRINO_HOST=127.0.0.1 SI_TRINO_PORT=18080 \
  python -m unittest discover -s tests -p test_dm_rows.py
python -m unittest discover -s tests -p test_dm_windows.py
```

Use the package development environment (with DuckDB) for the four deterministic SQL/config
fixtures, and the temporary Trino port-forward from [Local checks](#local-checks) for live checks. The fixtures
prove inclusive low/exclusive high, empty ranges, lookup-only changes and joined values at or
after high deferred into the following window. Expected rows are plain Python fixtures;
the SELECT under test is the actual project SQL.

Run another SI_DM window with no intervening ODS writes. It must succeed with zero source
rows and advance from the previous admitted high to its own high without opening SCD2
versions. `tests/test_dm_publication.py` checks exact run snapshots plus the live active
row IDs/hashes; SI_DM_WINDOWS names JSON containing `first`, `empty` (the full status JSON
for each exact run ID), and `active_before_empty` (the live source_id,
source_system_identifier, row_id and hash_key inventory captured before the empty run).
No run is selected by recency, and neither test resets watermarks. The full concurrent
writer/retry/repair matrix remains S8.F.

During this slice, an old claimed Beta attempt (423) had no recorded process start and
continued renewing after an interrupted API exchange. Package #326 fixes that defect.
The stack was upgraded to the merged package commit; reconciliation retained PROCESS
ATTESTED / QUERIES VERIFIED for the deleted original instance with operator reason and
all lease/fence/instance checks. DM attempt 429, interrupted during the controlled rollout,
used the same checked path. Attempt 427 retained VERIFIED process/query evidence. Recovery
of exact DM run 95 uses its existing identity, never an offset or audit edit.

The first recovered run correctly stopped at the next old fence (Gamma attempt 92), so its
success alone did not publish the later fixture rows. Reconciliation of that deleted original
instance removed the final unresolved source ending. Row checks use the subsequent matching
window, rather than assuming any successful DM run includes the latest source delivery.

Live validation on the merged package commit `10f4aa8c57d0a8085bb3a5ef1d79cded004d6137`:

| Exact DM run | Result | Source rows / rows written | Admitted low → high (UTC) |
|---|---|---:|---|
| 96 (attempt 431) | SUCCESS | 5,714 / 5,714 | 2026-11-04 08:32:40.758454 → 2026-11-05 01:01:11.384294 |
| 97 (attempt 432) | SUCCESS, empty | 0 / 0 | 2026-11-05 01:01:11.384294 → 2026-11-05 01:01:58.988918 |

The independent fact check passed (one test, 0.379 seconds), comparing six clean/incomplete
fixture rows, lookup names and exact client/CDC provenance; reject keys remain absent.
The empty-publication check passed (one test, 0.251 seconds), comparing all 5,714 active row
IDs/hashes before and after run 97 as well as both windows' recorded bounds. Four local
DuckDB SQL/config tests passed in 0.402 seconds, including the failing-first joined-high
case. Generator-image tests passed 15, with 11 explicitly skipped live/DuckDB checks;
the two new live checks and three SQL checks above ran separately. Validate checked six
pipelines and 66 tasks with zero failures/warnings. All manifests passed server dry-run.

The prior interrupted attempts remain in audit as expected recovery evidence. Schedules are
re-enabled after the controlled checks. Full held-writer, retry and old-run repair acceptance
remains S8.F; SI_STEWARD_BUSINESS now participates in the writer fence.

Local USER account names and passwords are stored in the gitignored `.env.demo-users`
(mode 0600): the admin plus demo-steward-a and demo-steward-b. Keep each newly created
local demo USER in that file. It is workstation-only and must never enter a bundle or PR.

## Stewardship checks

The four steward pipelines are unscheduled and require an upload in their declared format.

| Pipeline | File |
| --- | --- |
| SI_STEWARD_BUSINESS | `business-a.csv`, `business-b.csv` |
| SI_STEWARD_DS_AGENTS | `agents.xlsx` |
| SI_STEWARD_DS_CUSTOMER_TYPES | `customer_types.txt` (pipe-delimited) |
| SI_STEWARD_DS_SUPPORT_AREAS | `support_areas.csv` |

Get the files from [tests/fixtures/steward](tests/fixtures/steward/).
The project image needs to be rebuilt with the Excel extra before trying live XLSX uploads.
Use the project's
admin token to create USER accounts and grant access, then sign in separately for each user:

```sh
etl-craft --api http://localhost:8080 --project support_insights account add \
  --name demo-steward-a --kind USER --role viewer
etl-craft --api http://localhost:8080 --project support_insights access grant \
  --account demo-steward-a --role CAN_VIEW --reason 'Demo project discovery'
for pipeline in SI_STEWARD_DS_AGENTS SI_STEWARD_DS_CUSTOMER_TYPES \
  SI_STEWARD_DS_SUPPORT_AREAS SI_STEWARD_BUSINESS; do
  etl-craft --api http://localhost:8080 --project support_insights access grant \
    --account demo-steward-a --pipeline "$pipeline" --role CAN_UPLOAD \
    --reason 'Demo steward uploads'
done
# Repeat for demo-steward-b. Record the chosen passwords in .env.demo-users (0600).
env -u ETL_CRAFT_TOKEN XDG_CONFIG_HOME="$PWD/.state/steward-a-config" \
  etl-craft --api http://localhost:8080 --project support_insights login
```

The USER session must be used without the admin service token in the environment. Service
uploads intentionally create no human locks. The local validation used two viewer-role USER
accounts with project CAN_VIEW and CAN_UPLOAD on only these four pipelines.

Upload the three reference files to their corresponding pipelines. Each changes an original reference key and ends
with a detached SI_REFERENCE run; wait for its exact child run ID too. The business files
correct the same keys emitted by Alpha, Beta and Gamma. Deliver `valid` (90000) and
both steps of `correction` (90025) for each client as described in the source scenario
walkthrough. Wait for each run. The first correction delivery rejects the negative duration
and the second gives the steward a valid ODS row to edit. Let SI_DM publish this baseline.
Upload A as steward A and B as steward B:

```sh
env -u ETL_CRAFT_TOKEN XDG_CONFIG_HOME="$PWD/.state/steward-a-config" \
  etl-craft --api http://localhost:8080 --project support_insights upload \
    --pipeline-code SI_STEWARD_BUSINESS tests/fixtures/steward/business-a.csv --format json
```

For the two-uploader check, pause SI_STEWARD_BUSINESS with `--active-runs DRAIN`, admit a
controlled bad-header blocker file (its run is admitted but dispatches nothing while drained),
then upload business-a and business-b from their separate USER sessions; they wait behind that
run. Resume the pipeline. The blocker is an expected refusal with a failure alert;
both waiting files then enter one following run, retaining distinct upload IDs/accounts.
Check the exact receipt/run IDs through `uploads` and `status` rather than selecting by recency.
A separate upload-free manual run of a steward pipeline must fail permanently with
“no uploaded files in this run”; its FAILURE alert succeeds. These expected failures remain
audited, with no automatic retry of validation.

`SI_STEWARD_INPUTS` names JSON with `reference` entries for agents/customer_types/support_areas,
each containing `files`, plus `business.files`. Each file entry has `fixture` (repo-relative CSV),
`upload_id` and `account`. Run:

```sh
SI_STEWARD_INPUTS="$PWD/.state/steward-inputs.json" SI_TRINO_HOST=127.0.0.1 SI_TRINO_PORT=18080 \
  python -m unittest discover -s tests -p test_steward_rows.py
python -m unittest discover -s tests -p test_steward_validation.py
```

The live checks compare uploaded values and UPLOAD_ID through LND → PRS → CDC → PRE_ODS →
ODS, checking each uploader's CREATED_BY/UPDATED_BY on the SCD targets. Reference checks
compare DS and active DWH copies. The unit tests need the package development environment;
the generator-only image skips them explicitly. Validators accept optional LOCKED and check
types before landing; negative integer durations still reach business rules.

Run the next matching SI_DM window to publish corrections. Its independent input manifest
can add `reference_overrides` (table → fixture paths), `business_overrides` (CSV paths), and
`provenance_overrides` (`source_id:key` → exact writing pipeline/CDC task-run IDs). Expectations
apply these uploaded inputs to generator inputs/seeds, without reading project SQL.

### A. Refresh after a steward upload

A USER upload is an assertion of every value in the submitted row, so it locks all
supplied values, including unchanged fields.

1. After both business receipts load, inspect `ods.interactions` for the six
   `CLIENT_{ALPHA,BETA,GAMMA}-{90000,90025}` keys. Check the exact
   `upload_id` and `updated_by` against each receipt. The `stewardship` section in
   [scenarios.json](tests/fixtures/scenarios.json) gives the corrected query status and
   rating for every key. In the Data panel for
   `SI_STEWARD_BUSINESS.steward_preods_to_ods_interactions`, look up source ID 1 and
   `CLIENT_ALPHA-90000`. Every supplied value should be locked, with steward A
   recorded as writer of the changed query status and rating.
2. Run SI_DM for the next window, recording its run ID. For those six keys,
   `dm.customer_support_fact` should have exactly one active version each with the
   corrected query status and rating, stamped with that SI_DM run ID. After the
   following window, query the full history of those six keys. Count the versions
   with the corrected status and rating. The count should still be one per key,
   and the following run should have inserted no versions for the six keys.
   Wait for both runs in the audit mirror. Set
   `SI_STEWARD_DM_WINDOWS=<first-run-id>,<following-run-id>` and run
   `python -m unittest discover -s tests -p test_dm_rows.py` against Trino before
   sending further corrections or refreshes.
3. As a USER admin, send a POST to `/api/v1/projects/support_insights/values/unlock`
   with the JSON below and check the admin actor on the unlock event in the key's
   History. Then deliver Alpha's `steward_refresh` scenario. For
   `CLIENT_ALPHA-90000`, `work_time` changes from 15 to 35 while
   `OWNER CHECKED A` and rating 4 remain. On `CLIENT_ALPHA-90025`, work time is
   still locked at 15. Open the exact Alpha run's `alpha_preods_to_ods_interactions`
   task values. Expect `PROTECTED_ROWS=2` and `PROTECTED_VALUES=11` when both
   uploaded rows are in scope. The latter counts blocked changes to query status,
   rating, source lineage fields, and the still-locked work time. Deliver
   `replay` and `replay:2` for untouched key `CLIENT_ALPHA-90022` and verify
   that neither write creates a lock.

   ```json
   {
     "pipeline_code": "SI_STEWARD_BUSINESS",
     "task_code": "steward_preods_to_ods_interactions",
     "key": {"source_id": 1, "source_system_identifier": "CLIENT_ALPHA-90000"},
     "columns": ["work_time"],
     "reason": "Return work time to the source"
   }
   ```

4. Copy the header and the Alpha row from `business-a.csv` to a new file.
   Change `query_status` to `SECOND CHECK` and `work_time` to 35. Upload as
   steward B. Query status remains locked and records B's writer and receipt.
   Upload the row again with `LOCKED=false` and check the unlock event for B
   and the new receipt. All locks on this key should be gone. Deliver
   `steward_refresh` again. On this key the status returns to `RESOLVED`,
   rating returns to 3, and work time stays 35.
5. For the SCD1 reference example, use `SI_STEWARD_DS_AGENTS.steward_to_ds_agents`
   and agent 1 in `ds.agents`. Upload `agents.xlsx` as steward A and check
   `first_name=JOHN S8B`, its lock, writer and receipt. Send the same admin
   unlock request with the reference pipeline and task, `key={"agent_id":1}`,
   and `columns=["middle_name"]`. Check the unlock actor. The client feeds only
   read this reference seed. To refresh it, grant a SERVICE viewer project
   CAN_VIEW and pipeline CAN_UPLOAD and upload an XLSX copy with
   `first_name=JOHN` and `middle_name=B.`. The active row keeps `JOHN S8B` and
   takes `B.`. The exact merge task reports `PROTECTED_ROWS=1` and
   `PROTECTED_VALUES=1`. Steward B can next upload `JOHN VERIFIED` with `B.`
   and retain the first-name lock. Submit that row again with the native Excel
   boolean FALSE in LOCKED. Check that all locks are gone and the release names
   B and the receipt. Upload a fresh service workbook with `JOHN` and `C.`.
   Check those values and zero active locks. Wait for each exact reference
   trigger before the next upload. `dwh.ds_agents` retains SCD2 history for
   accepted reference changes. Mixed source and human protection on one SCD2
   target remains open.

### B. Refresh after a single value edit

Deliver Alpha's `late_update` first batch. On key `CLIENT_ALPHA-90023`, send
the following POST to `/api/v1/projects/support_insights/values` as a USER admin.
Look up the key in the same task's Data panel and verify that only `query_status`
is locked by the admin.

```json
{
  "pipeline_code": "SI_STEWARD_BUSINESS",
  "task_code": "steward_preods_to_ods_interactions",
  "key": {"source_id": 1, "source_system_identifier": "CLIENT_ALPHA-90023"},
  "values": {"query_status": "ADMIN VERIFIED"},
  "reason": "Verify the contact record"
}
```

Deliver `late_update:2`. In `ods.interactions`, the status remains
`ADMIN VERIFIED` and the contact timestamp changes from January 2 to
January 1, 2026 at 12:00:00. In that run's
`alpha_preods_to_ods_interactions` task values, check `PROTECTED_ROWS=1`
and `PROTECTED_VALUES=1`. Use the
[human overrides guide](https://github.com/etl-craft/etl-craft/blob/main/docs/guides/human-overrides.md)
for authenticated POST examples.

### Refuse files and unauthorized requests

Use a separate run per row in this table. In Uploads, choose the stated pipeline,
select the file, and keep the receipt and run IDs. Check the refusal reason in
Uploads or the validation attempt log. The corresponding `lnd.steward_*` table
must have zero rows for that receipt's `upload_id`.

| Submit | Expected reason |
| --- | --- |
| Business CSV with pipes replaced by commas | Found header, expected business columns and a corrected pipe-delimited file |
| Customer types TXT with pipes replaced by commas | Found header, expected customer type columns and a corrected pipe-delimited file |
| Business CSV with `query_status` removed | Found header and expected `query_status` |
| Agent workbook with `first_name` removed | Found header and expected `first_name` |
| Business CSV with `handle_time=bad-duration` | Found value, expected BIGINT |
| Business CSV with the Alpha row duplicated | Row 3, `CLIENT_ALPHA-90000`, expected unique key |
| Business CSV to SI_STEWARD_DS_AGENTS | Found `.csv`, expected `.xlsx` |
| Agent workbook to SI_STEWARD_BUSINESS | Found `.xlsx`, expected `.csv` |
| 2,097,153-byte CSV to SI_STEWARD_BUSINESS | Expected at most 2,097,152 bytes in validation |
| CSV above `Uploads.Max_file_mb` to SI_STEWARD_BUSINESS | Transport refuses the observed size before admitting a run |

Generate size cases locally with `truncate -s 2097153 /tmp/pipeline-limit.csv`
and `truncate -s 52428801 /tmp/blanket-limit.csv` for the default 50 MiB blanket
limit. If the connector declares another limit, use that many MiB plus one byte.
Remove the temporary files after the checks.

In a signed-in CAN_VIEW-only session, upload a business CSV to SI_STEWARD_BUSINESS.
Expect the account and pipeline in the refusal and a REFUSED receipt with no run.
The upload permission is CAN_UPLOAD. The current message says the upload needs a
viewer role or binding even for an account with project CAN_VIEW. In the same session, submit the requests in the package's
[human overrides guide](https://github.com/etl-craft/etl-craft/blob/main/docs/guides/human-overrides.md)
for the Alpha key and task above. Both edit and unlock require admin. Check the
account and missing role in each response and its REFUSED entry in `AUD_ACTIONS`.
As admin, start SI_STEWARD_BUSINESS with `run --pipeline-code SI_STEWARD_BUSINESS
--run-key missing-upload --reason "Check required upload"` and check its
validation attempt for `no uploaded files in this run` and `REQUIRE_UPLOADS=Y`.

The [offline stewardship suite](tests/test_steward_scenarios.py) runs the upload, permission, and protection checks against SQLite and DuckDB. Include `--with openpyxl` alongside the usual offline
test dependencies for the workbook cases.

The `*-restore` files return fixture values in each pipeline’s declared format and set LOCKED=false. Reference restore
batches include an unchanged control record. An entirely unchanged batch retains its prior
receipt/writer; `retained_metadata`, keyed by the reference ID in a file entry, records those
known prior values for the oracle. Duplicate file bytes are refused, including older retained
receipts; resume/rerun the recorded upload context for a retry. The local restore exercise
encountered an old identical one-row file, then used the declared two-row restore fixture.

## Run maintenance safely

Before the 02:00–03:00 UTC maintenance window, pause every writer pipeline (clients, DM, all
stewards, SI_REFERENCE and SI_SETUP) with `--active-runs DRAIN`, the default. Admitted runs,
including waiting Gamma runs and manual selections, stay IN-PROGRESS and dispatch no new task;
already executing writes finish with their own outcome. A cron skip alone does not stop active
dispatch. Use the Runs page and explicit status identities to confirm that no writer attempt is
still RUNNING; do not take only the most recent rows. Keep the pauses if a write does not
finish. Only then start SI_MAINTENANCE with an explicit run key.

The nightly SQL_SCRIPT tasks explicitly name the lake and audit mirror tables, including Gamma
signals. Task metadata names the base path and etl-craft selects its warehouse variant.
Trino keeps Iceberg optimization and snapshot and orphan expiry. PostgreSQL runs
`VACUUM (ANALYZE)` on each named table. Native DuckDB has no Iceberg snapshots or orphan files.
It analyzes each named table and checkpoints the database to reclaim eligible deleted space.
Databricks runs `OPTIMIZE` and `VACUUM` on each named table. Snowflake compacts its managed Iceberg
tables itself, so there the scripts only keep one day of Time Travel, and none for the signals.
Cloning copies only the audit tables that the views and checks read (`Cloning.Scope`), and
`maintenance_aud_mirror` names the same ones. On Snowflake and Databricks there are no copies, so that
script does nothing.

The tasks use RETRY_ON=NONE: statements commit independently, so inspect a failed statement before
any explicit retry. Trino's ALTER TABLE EXECUTE is opaque to the generic parser; validate
reports parser diagnostics but cannot infer the managed-target overlap warning here. The
independent inventory test checks every registered table plus the signal table. The DRAIN
pauses remain required. Native execution and full attempt statement logs are authoritative.

After success, resume each paused pipeline; drained runs continue under their original
admission, with no repair. Scheduled clients and DM use `--then wait`; unscheduled
reference/setup/steward pipelines do not use `--then`. An admitted Gamma event wait keeps its
original 55-minute deadline and can finish during the window; its downstream tasks wait for
resume. If the deadline passes first, the wait ends SKIPPED without a failure alert.
This procedure is run by hand; no workflow runs it.

Run `tests/test_maintenance_contract.py` for the explicit table/routine inventory and retry
policy. The live `tests/test_maintenance_rows.py` takes SI_MAINTENANCE_INPUTS containing the
exact maintenance `status`, `before` row snapshots, `gamma_before`/`gamma_after` status snapshots
and `writer_count_before`. It checks nine successful first attempts, unchanged selected
business row identities/hashes and the preserved Gamma wait start/deadline. Full historical
snapshot-retention acceptance stays in S8.H.

Local final-slice validation used the package build pinned at the time: setup run 135 created/checked
26 targets; business run 144 admitted two USER uploaders together and the independent oracle
verified attribution through ODS. Three reference corrections refreshed DWH history; restore/
unlock batches and DM runs 145/156 matched independent expectations. Maintenance run 158
completed all nine tasks on their first attempts (96 explicit statements), with no active
writer, unchanged selected row identities/hashes and Gamma run 157's original wait budget
preserved. The temporary holds and definition pauses were released afterward (that run
predates DRAIN pauses, which now replace the holds). Validation
checked all 11 pipelines and 108 tasks with zero failures/warnings.

## Measure and stop

Pods need LimitedSwap, not only `failSwapOn: false`. `cluster.sh` mounts
[`kubelet.conf`](infra/kubernetes/kubelet.conf), setting `memorySwap.swapBehavior: LimitedSwap`.
Every workload has memory requests and limits. Idle-heavy sources have low requests; Trino
requests 2.5 GiB against a 3 GiB limit to keep it resident.

```sh
kubectl exec deploy/generator -- cat /sys/fs/cgroup/memory.swap.max
sh infra/bootstrap/measure.sh idle
# Run the three source batches above, then obtain a fresh metrics-server sample.
sh infra/bootstrap/measure.sh batch
k3d cluster stop support-insights
# Resume the preserved cluster:
k3d cluster start support-insights
```

`memory.swap.max` must be greater than zero. Measurements include `kubectl top pods -A`,
`free -h`, `/proc/swaps`, host free disk and node storage/image disk use. The S8.B observations below include ETL workload and the Beta task process.

## Measured on this workstation

Measured on 2026-11-05 IST (2026-11-04 UTC), using package commit
`4a2fda2a6a83790b373856f63410266504302ebf`. Beta generated 1,000 inputs plus 250 updates;
run 43, ingestion attempt 381 loaded all 1,250 rows. All four partition items succeeded with
`max_parallel=2`, within the 256 MiB agent/task container. Its cgroup recorded:

| Beta ingestion observation | Measured value |
|---|---:|
| Memory peak | 200,548,352 bytes (191.3 MiB) |
| Memory current after ingestion | 18,288,640 bytes (17.4 MiB) |
| Container memory limit | 268,435,456 bytes (256 MiB) |
| Swap current after ingestion | 63,168,512 bytes (60.2 MiB) |
| `memory.swap.max` | 277,827,584 bytes |
| OOM / OOM-kill events | 0 / 0 |

The measured pod was `agent-ingestion-02-594bb4447f-gvwkx`, UID
`c3e1d835-ec22-420f-b639-241150c40ec5`, running the pinned ingestion image. The peak covers
its lifetime, including previous attempts and parent SDK imports. These are actual container
measurements including agent and child, not task reservation estimates. The current ingestion
deployments pass source-reader credentials to their task processes through the environment.

The idle snapshot follows the Beta run and removal of the admin pod. The post-batch snapshot
follows the three small client deliveries (runs 44–46). Both contain 33 pods and include all
three PostgreSQL instances, two UI copies and twelve agents:

| Observation | Idle | After client batches |
|---|---:|---:|
| `kubectl top pods -A`, summed working sets | 4,093 MiB | 4,917 MiB |
| Host `free -h`, RAM used | 10 GiB | 11 GiB |
| Host RAM available | 4.6 GiB | 3.7 GiB |
| Host `free -h`, swap used | 9 GiB | 9.2 GiB |
| NVMe swapfile used (`/proc/swaps`) | 0 | 0 |
| Node persistent storage (`du -sh`) | 2.1G | 2.1G |
| Node containerd storage (`du -sh`) | 11G | 11G |
| Host filesystem used / available (`df -h`) | 182G / 280G | 183G / 280G |

The active swap is zram; `memory.swap.max` was also positive in the generator in both
snapshots. Pod working sets exclude swapped pages and are included in host RAM. Disk values
retain the tools' human-readable units. A disk scan raced with containerd cleanup and was
retried successfully; the table uses the completed snapshots.

Validation: 14 local tests passed (six live checks skipped in that invocation); the separate
five live pipeline oracles passed in 2.850 seconds and the Gamma duplicate check in 0.457
seconds. Every candidate, including negative durations, reached PRE_ODS; only REJECT keys
were excluded from ODS. The missing-agent INCOMPLETE records reached ODS. Setup run 34
succeeded on 19 targets and reference run 35 on ten tasks. Original DS seed equality is
checked independently against the legacy inserts; prior uploaded DS seeds stayed locked,
and both replaceable seeds reported UNCHANGED on reapplication.

Kafka replacement preserved the topic ID and all four end offsets (307, 150, 262, 531).
An earlier parent-directory PVC mount was masked by the image's child volume, causing topic
loss and a correctly refused stale offset. The corrected mount persists its `broker/` logs;
local fixture replay used the audited `mark --offset` operation with a reason. No raw audit
edits or watermark bypass were used. Attempt 89 was separately reconciled through merged
package #325, recording PROCESS=ATTESTED and QUERIES=VERIFIED.

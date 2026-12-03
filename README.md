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
eligible. Each generator accepts `--rejectable` to produce bounded, parseable negative-duration
batches that reach business-rule evaluation. See [the project guide](project/README.md) for
source mappings, original reference seeds and independent row comparisons.

## Layout

- `project/`: team-owned connector, config CSV directory, SQL/Python/validation scripts,
  project migrations and folder-addressed reference seeds.
- `generators/`: retained three clients, bounded generation, SQLite state and Gamma webhook.
- `infra/kubernetes/`: S7.F role manifests, deployment-specific patches, sources and warehouse.
- `infra/bootstrap/`: cluster, local images, source policies and Trino schema bootstrap.
- `reference/legacy-sql/`: reference only, never executed by this deployment.

## Workstation and versions

This workstation has 14 GiB RAM, 12 cores, 15 GiB zram and a 16 GiB NVMe swapfile.
Use Docker, k3d 5.9.0, kubectl 1.37.2, Git, uv and OpenSSL. No Helm is required.
The cluster pins k3s v1.35.5-k3s1 and CloudNativePG 1.28.1's release manifest.
The service manifests pin their image versions. Local images have imagePullPolicy Never
for package roles; the generator tag is imported into the node. The engine has three PostgreSQL instances,
one required synchronous standby, and a transaction-mode PgBouncer Pooler for the two UI copies.
The controller and notification listeners connect directly to `engine-rw`.

Pinned package commit: the one in `ci/PACKAGE_COMMIT`. The validation job, `infra/bootstrap/build.sh` and every image tag in `infra/` use it.
The measured memory/disk figures are recorded below.
Images are built locally with that commit's S7.F Dockerfiles and imported with `k3d image import`.
Nothing is pushed to a registry. A release candidate's acceptance builds the same images around the
candidate wheel (`ETL_CRAFT_WHEEL`), verified by its SHA-256.

## Start the stack

Run from this repository. Stop the package development services first. Keep test temporary
files on disk at `$HOME/.cache/etl-craft/tests/tmp-codex`, use at most two workers and one suite.

`sh infra/bootstrap/up.sh` runs every step below and in [Bootstrap the project](#bootstrap-the-project)
without prompts and ends with schedules enabled (about 40 minutes). `ETL_CRAFT_WHEEL=path` installs a
candidate wheel instead of building one at `ci/PACKAGE_COMMIT`. The steps, one at a time:

```sh
sh infra/bootstrap/cluster.sh
sh infra/bootstrap/build.sh
kubectl apply --dry-run=server -f infra/kubernetes/services.yml
kubectl apply -f infra/kubernetes/services.yml
sh infra/bootstrap/sources.sh
sh infra/bootstrap/warehouse.sh
sh infra/bootstrap/tls.sh
sh infra/bootstrap/configure.sh
kubectl apply --dry-run=server -f infra/bootstrap/admin.yml
kubectl apply -f infra/bootstrap/admin.yml
kubectl wait --for=condition=Ready pod/craft-admin --timeout=120s
```

`warehouse.sh` uses the Trino CLI to create the schemas. The package never creates warehouse
schemas. Iceberg REST uses a persistent SQLite catalog; `minio-lake` stores lake data, bundles
and logs. `minio-gamma` is a separate source service.

Create the first admin through the package CLI. For setup, pipe your chosen password on
stdin (a single line); login prompts for it interactively:

```sh
kubectl exec craft-admin -- sh -c "sed '/^  Project:/d' /project/craft-connector.yml > /state/bootstrap.yml"
kubectl exec -i craft-admin -- etl-craft --config /state/bootstrap.yml setup --admin-name admin --password-stdin
kubectl exec -it craft-admin -- etl-craft login
kubectl exec craft-admin -- etl-craft project add --project support_insights --reason 'Demo bootstrap'
kubectl exec craft-admin -- etl-craft pool add --name ingestion --reason 'Demo ingestion capacity'
kubectl exec craft-admin -- etl-craft pool add --name warehouse --reason 'Demo warehouse capacity'
```

Enroll one host service token and twelve distinct, pool-bound agent tokens. The script
keeps the private credentials under ignored `.state/`: a new cluster's Engine DB registers the
saved values again (`token create --token-stdin`), so they outlive the cluster.
Each one-replica S7.F agent Deployment has its own Secret, containing only ETL_CRAFT_TOKEN.
A shared token cannot be scaled across multiple agent processes.

```sh
sh infra/bootstrap/enroll.sh
kubectl apply --dry-run=server -k infra/kubernetes
kubectl apply -k infra/kubernetes
for deployment in $(kubectl get deployment -o name); do
  kubectl rollout status "$deployment" --timeout=300s
done
# Keep craft-admin until the project bootstrap below finishes.
```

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

## Try a package change without rebuilding

`infra/bootstrap/update.sh [CHECKOUT]` re-installs the etl-craft package from a local checkout
(default `../etl-craft`) on top of the pinned project image, re-imports the images under their pinned
tags, stops the etl-craft processes, migrates the Engine DB from a fresh admin pod and restarts them. It
keeps the cluster, the Engine DB and every token; runs in flight are lost (they can be recovered).
It also updates the host command line in `.state/cli` and rebuilds lineage and the catalog with the new
package. The images no longer match their pinned commit afterwards, so it is a
development loop: release with a new pin and `build.sh`.

Check the Engine DB's compatibility before using this update path. The current package requires
the `baseline-0.9.0` migration record. An Engine DB created by an earlier build needs a fresh
bootstrap. [Engine DB upgrade guide](https://docs.etl-craft.dev/dev/deploying/engine-db/#upgrading)

## Bootstrap the project

Keep schedules disabled while installing a fresh project. Set the email routing as an admin.
The controller sends through this channel when a subscribed pipeline ends FAILED.
See the package's [alerts guide](https://docs.etl-craft.dev/dev/guides/alerts/).

First deploy a project copy without seeds. Keep `columns.csv` in the copy because task lineage
references those columns. Then run SI_SETUP to create its managed targets. Warehouse schemas come from `infra/bootstrap/warehouse.sql`.

```sh
ci/install.sh "$PWD/.state/cli"
export PATH="$PWD/.state/cli/venv/bin:$PATH"
export ETL_CRAFT_TOKEN="$(cat .state/host-token)"
etl-craft --api http://localhost:8080 alert-channel set --project support_insights \
  --name support_team --kind EMAIL --recipients support-team@example.test --reason 'Demo failure alerts'
bootstrap_project=$(mktemp -d)
cp project/craft-connector.yml "$bootstrap_project/"
cp -R project/config project/python_scripts project/sql_scripts project/validation_scripts "$bootstrap_project/"
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir "$bootstrap_project" --plan
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir "$bootstrap_project"
etl-craft --api http://localhost:8080 --project support_insights run \
  --pipeline-code SI_SETUP --init-only --run-key bootstrap-setup
```

Wait for that exact run to end SUCCESS using `status --pipeline-code SI_SETUP --run-id ID`.
Deploy the full project to load the seeds and refresh the pipelines.
Remote deploy does not send or apply `migrations/`. Have the deployment administrator apply any
reviewed project migrations on the controller's host. [Remote CLI guide](https://docs.etl-craft.dev/dev/guides/remote-cli/)

```sh
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir project --plan
etl-craft --api http://localhost:8080 deploy --project support_insights --project-dir project
etl-craft --api http://localhost:8080 --project support_insights run \
  --pipeline-code SI_REFERENCE --init-only --run-key bootstrap-reference
# Wait for this exact SI_REFERENCE run to end SUCCESS before enabling schedules.
sed -i 's/Allowed_auto_restarts: NONE/Allowed_auto_restarts: SCHEDULE|ALWAYS/' .state/engine.yml .state/ui.yml
kubectl create configmap etl-craft-config --from-file=engine.yml=.state/engine.yml \
  --from-file=ui.yml=.state/ui.yml --from-file=agent.yml=.state/agent.yml \
  --from-literal=api-url=https://traefik.kube-system.svc --dry-run=client -o yaml | kubectl apply -f -
kubectl rollout restart deployment/etl-craft-controller deployment/etl-craft-ui
# A new deployment has no catalog: build it once the warehouse tables exist.
etl-craft --api http://localhost:8080 --project support_insights lineage --re-parse
etl-craft --api http://localhost:8080 --project support_insights generate-docs --with-warehouse
kubectl exec craft-admin -- etl-craft logout
kubectl delete pod craft-admin
```

Source credentials live
in the FILE provider mounted on controller/API pods only. The controller/API host configuration resides on the project PVC, so uploads and processed
uploads share one mount across both UI copies and the controller. The project guide covers
maintenance pauses and source policies.

## Configuration through CI

Metadata is code in `project/config/`. Pipeline, rule and stewardable-pipeline edits are pull
requests; access grants use the package's admin commands outside config CI; retiring a row sets
`ACTIVE_FLAG = 'N'`. Nobody edits the Engine DB by hand.

- **`validate.yml`** runs on every pull request on a GitHub-hosted runner without secrets.
  Run the same local walkthrough with Git and `uv` by invoking `ci/validate.sh`. It builds the
  wheel at `ci/PACKAGE_COMMIT`, initializes SQLite and DuckDB, creates the admin, project, pools
  and email channel, then runs `deploy --plan`, `deploy` and `validate` on a scratch project.
  The real seed files load into DuckDB. `SI_CI_WORK=dir` keeps the scratch folder. It first
  refuses any SQL line over 100 characters (`ci/sql_layout.py check`; a lone string literal may
  run longer); `ci/sql_layout.py same BEFORE AFTER` proves a reformat changed layout only.
- **`deploy.yml`** runs after approved changes to `project/` or `ci/PACKAGE_COMMIT` reach `main`,
  or through **Run workflow**, in the
  reviewed `production` environment on the self-hosted runner labelled `support-insights`.
  Using the developer token, it runs `deploy --plan`, `deploy`, `validate`,
  `lineage --re-parse`, `generate-docs --with-warehouse` and the `SI_REFERENCE` run, all with
  `--api`. The reference run records the GitHub Actions run URL as its reason.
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

**`e2e.yml`** is the release candidate's acceptance run. Start it with **Run workflow**, giving the
candidate wheel's HTTPS link (its GitHub release asset) and SHA-256. After a production reviewer
approves it, the self-hosted runner:

1. verifies the wheel's SHA-256;
2. deletes the demo cluster and recreates it with `up.sh` and that wheel, so it replaces the running
   demo;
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
   - `s8f-window`: SI_DM's window stops at the start of Alpha's held merge, so Beta rows written
     meanwhile wait for the next window; that window, retried after its agent is killed, keeps its
     bounds and gives every changed key one active DM row; a waiting Gamma run does not hold it; an
     empty window advances the cursor; the agents offer 3 ingestion and 9 warehouse slots, Beta's
     agent peaks under 256 MiB and the stack stays near 13 GB.
   The checks that stop MongoDB or kill an agent start their own runs between schedules, and wait
   for a quiet slot first. S8.F's check 7, the browser checks and S8.H's scenarios
   (`results/scenarios/<id>.json`) follow;
5. uploads the run logs, the catalog and the results as the `e2e-evidence` artifact;
6. writes `example-support-insights.json` (`ci/manifest.py`) for the package release pull request,
   as the package's `release/README.md` describes.

The saved credentials are registered again by `up.sh`, as above.

The runner recreates the cluster through this host's Docker, so it runs on the host, not in the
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
  `run_duration_sec`) over the audit tables that cloning mirrors into `aud_mirror`, one row per successful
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
- **Cloning** is on (`Scope: AUD`, every five minutes) into `aud_mirror` on Trino over Iceberg.
  The validation cycle copied 65 audit tables. Wait for cloning to finish before checking the views
  so they can see the corresponding pipeline, task attempt and rule records.

In the UI, open **Pipelines**, select **SI_VIEWS**, and open the exact run ID printed by
the command. Verify both CREATE_VIEW tasks ended successfully. In **Catalog**, look up
`vw.customer_support_fact_view` and `vw.data_metrics_view` and open each view's column list.
Trino's Iceberg connector requires the committed window column to use `timestamp(6)`.

The view reference checks live in `tests/test_views.py`, in the S8.F acceptance suite.
Use the Trino port-forward described below and set `SI_TRINO_PORT=18080` when running it.
The live checks need completed client and SI_DM runs, mirrored audit, a rejected new key,
and a published steward correction. For the replacement case, set `SI_VIEW_RUNS` to the
JSON captured from the first run before loading the second. The fixture records the direct
`stage_validity` result and the first run's complete metrics row under `first.view`, along with
`second_run_id`. The synthetic audit case exercises failed attempts, non-REJECT rules and
load rejects with the package development environment's DuckDB extra.

## Source bounds and batches

Each client has a fixed 10,000-business-key space and a 1,000-input-row maximum batch, and
batches can be generated at will: the key space bounds what the warehouse holds. The update
share is fixed at one per four inputs; named deterministic cases and truth fixtures remain S8.H. The UI's random input range
is 100–1,000. Run one batch per client at a time.

```sh
kubectl exec deploy/generator -- python generators/client_alpha_data_generator.py 1000
kubectl exec deploy/generator -- python generators/client_beta_data_generator.py 1000
kubectl exec deploy/generator -- python generators/client_gamma_data_generator.py 1000
```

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

## Local checks

The generator image carries its pinned dependencies. Run its tests without installing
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
  "support-insights-generator:$(cat ci/PACKAGE_COMMIT)" -m unittest discover -s tests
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
  "support-insights-generator:$(cat ci/PACKAGE_COMMIT)" \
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
measurements including agent and child, not task reservation estimates. Provider files and
source-password environment variables are absent from the agent container; declared credentials reach its admitted
child through the task-secret pipe.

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
fixtures, and the temporary Trino port-forward described above for live checks. The fixtures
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

The four steward pipelines are unscheduled and require an uploaded CSV. Use the project's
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

Upload `tests/fixtures/steward/agents.csv`, `customer_types.csv` and `support_areas.csv` to
their respective SI_STEWARD_DS pipelines. Each changes an original reference key and ends
with a detached SI_REFERENCE run; wait for its exact child run ID too. The business files
correct the existing Alpha and Beta keys CLIENT_ALPHA-9000 and CLIENT_BETA-9000, preserving
source identities:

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
can add `reference_overrides` (table → CSV paths), `business_overrides` (CSV paths), and
`provenance_overrides` (`source_id:key` → exact writing pipeline/CDC task-run IDs). Expectations
apply these uploaded inputs to generator inputs/seeds, without reading project SQL.

The `*-restore.csv` files return fixture values and set LOCKED=false. Reference restore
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

The nine SQL_SCRIPT tasks explicitly cover the 32 lake tables, including Gamma signals.
They use RETRY_ON=NONE: statements commit independently, so inspect a failed statement before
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

Local final-slice validation used the pinned package commit above: setup run 135 created/checked
26 targets; business run 144 admitted two USER uploaders together and the independent oracle
verified attribution through ODS. Three reference corrections refreshed DWH history; restore/
unlock batches and DM runs 145/156 matched independent expectations. Maintenance run 158
completed all nine tasks on their first attempts (96 explicit statements), with no active
writer, unchanged selected row identities/hashes and Gamma run 157's original wait budget
preserved. The temporary holds and definition pauses were released afterward (that run
predates DRAIN pauses, which now replace the holds). Validation
checked all 11 pipelines and 108 tasks with zero failures/warnings.

## Browser single sign-on

After installing a package with browser-redirect SSO support, run
`sh infra/bootstrap/sso.sh` using the HTTPS origin stored in `.state/sso-domain.txt`
(or pass that origin once). The script registers the public Dex client's browser callback
at `<origin>/ui/signin/callback`, keeps `/device/callback` for CLI login, and routes `/dex`
to Dex and the rest to the UI through one public ingress. Forward the existing tunnel to
that ingress, rather than directly to Dex. Dex's Google callback remains `<origin>/dex/callback`.

The script generates `.state/browser-state-secret` once, adds `BROWSER_STATE_SECRET` to the
existing secret sources, and configures `Auth.Browser_state_secret` as that variable name in
`.state/ui.yml`. The existing `Docs_site.External_url` carries the same public origin.
No secret value goes into YAML or Git. Local test-user credentials are kept in ignored
`.env.demo-users` with mode 0600. Click **Sign in with SSO**, select the local test user or
Google, and return directly to the app; CLI device login still uses its approval code.
Google may require the owner's interactive login when automation is refused.

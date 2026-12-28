# Changelog

## [Unreleased]

- `ci/validate.sh` now runs every offline test file in `tests/` (`pytest -q -n 2 tests/` with
  `etl-craft[duckdb,ui,excel]`, `httpx2`, and `generators/requirements.txt`) instead of only
  `test_portable_sql.py`. Fixed `tests/test_sso_bootstrap.py` (stub `kubectl` hung reading
  stdin under pytest and stub `uv` skipped `PY_CONNECTOR`/`PY_INGRESS`),
  `tests/test_generator_status.py` (uses a temporary `ORCH_LOG_DIR` instead of `/app/logs`),
  and `tests/test_steward_scenarios.py` (self-contained `sys.path` setup). Removed the DuckDB
  `TIMESTAMP(6) WITH TIME ZONE` rewrite from `tests/test_load_rejects.py` now that etl-craft
  0.9.0a16 translates declared types itself, and extended `tests/test_portable_sql.py` to check
  `business_rules.csv` and verify Trino-only syntax is rejected. Updated README local test
  instructions (`httpx2`).
- `ci/warehouse-run.sh` also runs on Snowflake (managed Iceberg tables) and Databricks (UniForm),
  with the Engine DB on the platform's own PostgreSQL (S8.L). etl-craft copies no audit tables there:
  Snowflake mirrors its Postgres, Databricks reads Lakebase through Unity Catalog, and `aud_mirror`
  holds views on them (`ci/hosted.py`). On Databricks the Engine DB moves to Lakebase for the checks
  that read audit tables. The run gives its images only the driver it needs, creates its schemas in
  the cloud databases and drops them at the end. Every maintenance script has a variant for both, and
  each run on any warehouse now also runs `SI_MAINTENANCE` and `SI_EVENT_MAINTENANCE`.
- A client run that fails after its history merge no longer loses rows. The next run reads the same
  source range again, but the merge finds those rows unchanged, so they kept the failed run's id and
  never reached ODS: 675 of Beta's records in a PostgreSQL run. `*_prs_to_cdc` now read the history
  of every run since the last successful one (`PIPELINE_RUN_ID_FILTER=SINCE_LAST_SUCCESS`, etl-craft
  0.9.0a16). New check `s8f-next-run`; `reconcile` counts the rows that failed runs left behind.
- New check `s8f-outage` (S8.F check 10): the warehouse is away for two minutes while Alpha merges and
  SI_DM loads, and the mart gets each of Alpha's rows once without an operator. A cloud warehouse
  cannot be stopped, so there etl-craft's containers lose their route to it. DuckDB is a file inside
  each task and has no such check.
- `s8f-reconcile` follows the next run when a newer batch replaced the landing table before it looked,
  and `s8f-window` waits 15 minutes for Beta instead of 5. A check that waits for a client's next
  scheduled run waits up to two hours instead of one, because none starts between 02:00 and 03:00
  UTC. The memory budget for Beta's agent is 384 MiB on Snowflake and Databricks too, whose drivers
  are larger. Business rules cast texts to `VARCHAR(40)`, because Databricks refuses a `VARCHAR`
  without a length.
- Cloning copies only the 11 audit tables that the views and checks read, instead of all 69.
  It needs etl-craft 0.9.0a16. `tables.csv` and `columns.csv` declare all of them: three were
  missing, so a deployment after the first copy reported 21 of their columns as schema drift.
- The warehouse database is named `support_insights` on every warehouse: the Trino, Snowflake or
  Databricks catalog, the PostgreSQL database, the DuckDB file and the seed folder. It was
  `warehouse`, after the demo's first Trino catalog. The agent pool, the storage bucket and the
  compose service keep that name. Build an existing demo again, because every table name it has
  recorded starts with the old catalog.
- `project/config/tables.csv` no longer sets snapshot and orphan periods on the `aud_mirror` tables.
  Only Trino can apply them, so on any other warehouse they failed every daily purge and no history
  expired. On Trino, `SI_MAINTENANCE` already expires those tables after the same seven days.
- The acceptance checks also run on DuckDB: they read its one `information_schema` and its column
  names in any case, and hold a merge before it can end between two looks.
- Security updates. The Trino client is 0.341.0, which no longer installs `orjson` (four open
  advisories, no fixed release). MongoDB 8.0.40 closes CVE-2025-14847, which lets anyone who can
  connect read server memory and is being exploited; Kafka 4.2.2 closes CVE-2026-111108 and
  CVE-2026-111115. MinIO moves from `pgsty/minio`, which stopped getting updates in August, to the
  same project's new name, `pgsty/silo`, at `RELEASE.2026-12-16T00-00-00Z`. The image builds use
  uv 0.13.17 and the current `python:3.11-slim-bookworm`, and drop its `pip` and `setuptools`.
  Existing Kafka, MongoDB and MinIO volumes open unchanged.
- Acceptance check fixes from the first S8.L PostgreSQL run: the mirror wait clones on every poll
  (the keys commit after the first clone and Cloning is daily); `clone` and `generate-docs` pass
  `--yes` for the PROD profile; the recovery alert matches etl-craft's
  `<pipeline>: FAILURE · run <id>` subject; window timestamps use a literal every warehouse reads
  instead of Trino's `from_iso8601_timestamp`; the catalog check flags only incomplete lineage,
  outside both maintenance pipelines, since every `SQL_SCRIPT` reads "unmanaged".
- The image build scripts set `DOCKER_BUILDKIT=1`: without the buildx plugin Docker now refuses
  with its install link instead of warning and falling back to the deprecated legacy builder.
  `ci/e2e-bootstrap.sh` already needed BuildKit for `--build-context`.
- `ci/warehouse-run.sh` sets `ALLOWED_AUTO_RESTARTS=SCHEDULE|ALWAYS` in its shell before
  recreating the UI and controller. The value it appended to the env file lost to the exported
  `NONE`, so the controller started no scheduled runs and the run waited for SI_CLIENT_ALPHA.
- Added `ci/warehouse-run.sh` and `infra/compose/`: one sequential acceptance run on PostgreSQL or
  DuckDB as the warehouse, on a fresh docker compose stack that is removed afterwards (S8.L). The
  checks select the runtime and warehouse through `ci/runtime.py`; the Gamma webhook lands files
  for DuckDB. The PostgreSQL run needs etl-craft 0.9.0a15 or later (etl-craft #667).
- The S8.H recovery repair is a managed `OVERWRITE_TABLE` task instead of a `SQL_SCRIPT` that
  updated a managed target, which etl-craft 0.9.0a14 validation refuses.

- Split the `etl-craft-ui` Deployment probes so `livenessProbe` calls `/health/live` and
  `readinessProbe` calls `/health/ready`, matching `etl-craft-controller` and the etl-craft
  deployment docs (S7.CB, etl-craft #592). Both UI probes previously targeted `/health`, which
  checks the Engine DB, causing repeated UI container restarts during transient Engine DB
  unavailability and leaving no ready UI endpoints during deploy run 51007251293's HTTP 503.

- Made shared project SQL portable and added warehouse variants for the remaining
  dialect-specific statements. Trino keeps its existing parsing and Iceberg maintenance.
  PostgreSQL vacuums and analyzes the named tables. DuckDB analyzes them and checkpoints
  the database.

- Cloning runs once a day (`Every_minutes: 1440`) instead of every five minutes. On Trino over
  Iceberg every mirror write is its own commit and its own small file: `aud_protection_events`
  held 8,250 files for 457,465 rows, one cycle took 2,731 s for 7,247 changed rows, and the
  nightly compaction timed out. The acceptance checks that read `aud_mirror` run
  `etl-craft clone` before they wait.
- SI_DM's `ods_to_dm` gets `TASK_TIMEOUT_SECONDS=3600` instead of the project's 600-second
  default. Once 0.9.0a12 released its window fence, run 3173 admitted seven days of backlog
  (2026-12-13 12:57 to 2026-12-20 17:56) and both attempts timed out mid-merge. A catch-up
  window, here and in each S8.L warehouse run, needs more than ten minutes.
- Nightly SI_MAINTENANCE gains `maintain_aud_mirror`: `optimize`, `expire_snapshots` and
  `remove_orphan_files` on all 73 Cloning mirror tables in `aud_mirror`. Cloning rewrites
  changed keys every five minutes and nothing compacted the mirrors, so
  `aud_mirror.aud_agent_request_receipts` grew to 118,991 files for 60,631 rows. Each Cloning
  delete then took 55 to 158 seconds on Trino's single CPU, Gamma's 30-second event probe timed
  out, and two 0.9.0a11 deploys failed validation. A one-off compaction brought it to one file.
- The nine failure-alert tasks name the event instead of saying "failed": subject
  `$$pipeline_code: $$trigger · run $$pipeline_run_id`, body with `$$trigger` and the run's
  `$$status`. A `LOST` attempt that a retry recovered (Gamma run 1842) no longer arrives as
  "SI_CLIENT_GAMMA failed".
- The Iceberg REST catalog gets a 512 MB heap (pod limit 768 Mi) and exits on
  `OutOfMemoryError`. With 256 MB it ran out of heap loading audit-mirror tables, kept
  answering with errors until the liveness probe killed it minutes later, and failed every
  Trino query meanwhile (25 restarts in four days; most of Gamma's failed runs on 2026-12-16
  and 17).
- `aud_mirror.aud_cfg_pipelines_history` declares the `commit_positions` column that
  etl-craft 0.9.0a8 added; without it, re-parse refused every pipeline over schema drift.
  The three `*_cdc_to_preods` `APPEND_TABLE` warnings under `COMMIT_POSITIONS=RUN` are
  accepted: each run's `*_preods_delete` empties the stage first, so a re-read run does not
  append twice.
- Alpha, Beta and Gamma set `COMMIT_POSITIONS=RUN` (etl-craft 0.9.0a8): their offsets and
  consumed objects commit only when the run ends `SUCCESS`, so a run that fails after landing
  (Gamma 979, 988, 998) no longer loses its objects; the next run reads them again.
- The deploy's image import tries up to three times, 15 seconds apart: right after the build
  its stream to the Docker socket sometimes closes, and the same import succeeds moments later.
- Bootstrap and deploy select one etl-craft version from PyPI. Deploy applies infrastructure
  on every run, upgrades the role images when the selected version changes, and upgrades the
  Engine DB in place. A refused migration fails the deploy as an etl-craft defect, with no
  rebuild remedy.
- `sh infra/bootstrap/up.sh --fresh` recreates the demo by hand; no upgrade needs it. Candidate
  wheel installation remains confined to the disposable release evidence workflow.

- Pins etl-craft c7b12d14 (#568): the erasure coverage cache keeps one entry per deploy, so
  SQL writes stop timing out on erasure-filter lookups whichever pipeline's run asks.

- Pins etl-craft 96207140 (#567). SQL writes no longer time out with "agent API unavailable"
  once a key is erased: the API re-traced the project's lineage for every write. The nine
  `ALERT_ON` alerts no longer appear at the start of every run; they send from their own alert
  run after the run ends. The new `alpha_source_alert` is a condition alert on
  `alpha_source_to_lnd.FAILED` that mails inside the run.

- Pins etl-craft 352941f2 for #561, #565 and #566: the Engine DB mirror wrote 20 rows per Iceberg
  commit, about 478 commits an hour on `aud_business_rules_results`. Each commit rewrites a
  metadata file that lists every snapshot, so the lake grew by about 9.5 GB an hour and the
  Iceberg catalog ran out of heap. Mirror batches now commit 1,000 rows in a few statements,
  and Trino mirrors keep only their ten newest metadata files. Tables with a timestamp in
  their primary key, such as `AUD_ERASURE_SUBJECTS`, clone again: before, every cycle stopped
  there once an erasure was registered.

- `s8h-erasure` proves standing personal-data erasure: a new `erasure_resend` scenario delivers
  interaction 90035 twice, and the key stays out of landing, PRS and CDC after it is erased and
  resent.

- Alpha scenario documents are stamped with the delivery time instead of a fixed 2026-01-02. The
  source collection's TTL index expires documents two days after `created_at`, so MongoDB
  deleted every scenario document within a minute, before Alpha's load could read it.

- Alpha's load reads up to 5,000 documents a run instead of 1,000. The loops write about
  5,500 documents an hour and Alpha read at most 4,000, so its backlog only grew: on
  2026-12-06 it was 12,600 documents, about three hours of delay.

- The generator remembers which client loops are started and resumes them when its pod
  restarts, after a rollout or a laptop reboot. Before, every restart stopped them, Gamma's
  run waited for events that never came and the client loads read no new rows.

- `ci/operations_checks.py` proves task holds, cancellation, SQL watermarks and run parameters
  by starting, holding and stopping SI_VIEWS and SI_DM runs. It refuses PROD; the e2e workflow
  runs it on the disposable deployment. `build.sh` now checks that all five images reached the
  k3d node, and the README's rollout steps resume unscheduled pipelines without `--then wait`,
  restart the generator loops and say which runs PROD acceptance needs.

- `ci/coverage_checks.py` runs sixteen read-only checks against the demo, PROD or disposable,
  and the e2e workflow adds their results to the release manifest. The README's coverage
  matrix names each row's check, the S8.F acceptance checks that already prove 9 more rows, and
  the package evidence for the 6 rows one stack cannot show.

- Pin etl-craft to db97c2c (#557). Steward uploads keep a row's `CREATED_BY` as its creator and
  stamp only `UPDATED_BY` (#552); validation scripts appear in the UI's source tab and the
  catalog (#553); filelock, cross-spawn and minimatch carry their security fixes (#557).

- Steward correction files with a header and no rows are refused at validation, naming the
  file, instead of being accepted and loading nothing.

- The connector names its project again (`Orchestration.Project: support_insights`). Engine
  paths that pin a published connector read the project from it.

- Pin etl-craft to 04aa33ac (#548): deploy applies config to the selected project when the
  connector names none, and deploy and controller start build the catalog automatically.

- The config files carry every package column. Every table and column has documentation.
  Pipelines have SLAs taken from measured PROD durations, and alert tasks subscribe to
  `SLA_BREACH` and `LOST` as well as `FAILURE`. UAT and PROD enforce SLAs; DEV and SIT do not.
  Empty `calendars.csv` and `calendar_holidays.csv` record that the project uses no calendar.

- Ingestion agents read MongoDB and Gamma source credentials from a dedicated Kubernetes Secret.
  The Gamma reader is restricted to reading the Gamma source bucket. The local acceptance image
  includes PyYAML for the view checks. Roadmap links use heading anchors instead of line numbers,
  so they stay correct when the pin moves.

- S8.K slice 1 ([#541](https://github.com/etl-craft/etl-craft/pull/541)). Require an explicit Support Insights profile and define DEV, SIT, UAT and PROD connection,
  catalog, and retention settings. Pin etl-craft to 27d06cc4 (#546), with #542 profiled
  connectors, #543 `Object_store` and `Deployment.Topology`, and #539. Resident PROD
  acceptance only reads runs and views. Full acceptance requires a disposable runner.
  The controller, UI and agents read one connector file with native storage profiles.

- Client generators issue interaction IDs from a growing sequence starting at 100,001 instead of
  wrapping inside a fixed 10,000-key space. Every batch now brings new interactions, and one input
  in four revises one of the 5,000 most recently issued records. SI_DM loads show inserts as well
  as updates again. Records 1–10,000 remain as history; scenario keys 90,000–90,099 stay outside
  the sequence.

- Demonstrate stewardship on deterministic Alpha, Beta and Gamma records. Agents use XLSX,
  customer types use pipe-delimited TXT, and business interactions and support areas use CSV.
  The project image includes Excel support and pins etl-craft #537 for staged XLSX uploads.

- Pin the demo to etl-craft #531. Normal rule checks retire flags for deleted stage rows.
  Client appends set incompatible durations aside in the PRE_ODS reject table. Beta accepts
  H:MM:SS and whole seconds. Check 2 reports load rejects separately from rule flags.
  Replace the generators' negative-duration switch with repeatable
  named scenarios and a mixed batch. Gamma decodes empty CSV cells as NULL. Client rules flag
  negative native identities and supplied invalid ratings or durations, including unknown Gamma
  rating labels. See the README for the expected outcomes and load-reject recovery.

- `e2e.yml` (manual) recreates the demo from a candidate wheel given by link and SHA-256, delivers
  fixed batches, waits for the client runs and SI_DM, runs the acceptance checks, uploads logs and
  the catalog, and writes the release results manifest. `infra/bootstrap/up.sh` runs the whole
  bootstrap without prompts; `build.sh` takes `ETL_CRAFT_WHEEL`; `cluster.sh` sets the previous
  Engine DB's tokens aside; `deploy-token.sh` issues the deploy token again; `runner.sh` replaces
  the runner with a host runner that drives Docker.

- The twelve SQL scripts that read one run's rows filter with `$$pipeline_run_id_filter`, which
  is `1=1` on a full refresh, instead of `pipeline_run_id = $$pipeline_run_id`. A full refresh now
  rebuilds CDC from PRS history and reads every landed row. Their tasks set
  `PIPELINE_RUN_ID_FILTER=true` and `PIPELINE_RUN_ID_SUBSTITUTION=false`.

- Pin etl-craft at `2cd3ac6`: idle agents stop loading the Engine DB, the first bundle load takes
  about a second, every UI page has a Back button, and task logs open with the task's context and
  close with its outcome.

- Every Python script logs through `task.logger`: where it reads from, its starting position,
  each object or partition it reads, and how many rows it landed. The lines appear in the task log.
- Preserve reporting validity by successful client run using mirrored audit counts.
  Data metrics now show `load_reject_count` and return NULL validity when no rows were checked.
  The fact view preserves the committed SI_DM watermark to the microsecond.

- Pin etl-craft at `a77c77d`, deploy and validate the project with the pinned CLI, and route
  pipeline failure events through an administrator-managed EMAIL channel.

- Declare the mirrored upload-audit and reference-source columns so the customer-support view’s upload
  provenance traces during ordinary catalog builds without a warehouse schema lookup. Keep
  mirrored pipeline-audit full-refresh columns aligned with the current package. Declare the
  dictionary source schema and document source/column lineage for all seven ingestion tasks.

- Dex browser sign-in uses the public PKCE client and `/ui/signin/callback`, alongside the
  existing CLI device callback. Bootstrap configures a persistent state-signing secret through
  the existing secret source, a public UI URL, and shared Dex/UI ingress; Google keeps its
  existing Dex callback. Local test credentials stay in ignored mode-0600 storage.

- Add `SI_VIEWS` with the two `CREATE_VIEW` tasks: the customer support fact view over
  `dm.customer_support_fact` (active versions, ODS and SI_DM provenance kept apart, steward and upload,
  last committed window and freshness, rejected keys excluded) and the data metrics view over the audit
  tables cloned into `aud_mirror`; enable `Cloning` (`Scope: AUD`).
- Add the configuration CI: `validate.yml` (pull requests, no secrets, a local DuckDB warehouse via
  `ci/validate.sh`) and `deploy.yml` (push to `main`, self-hosted runner, reviewed `production`
  environment, one developer token), with `ci/PACKAGE_COMMIT` as the single package pin for both.
- Add all four upload-only steward pipelines with typed file validation, receipt provenance,
  per-row uploader attribution and detached reference-history refresh.
- Add nightly explicit Iceberg maintenance and the documented DRAIN pause protocol.
- Fence SI_DM on the business steward writer; extend independent expectations with uploaded
  business/reference corrections and exact row-level provenance.
- Store local USER credentials in ignored .env.demo-users (0600), excluded from build contexts.

- Pin package #326 to stop and fail task processes after interrupted START reports.
- Add independent six-hour SI_DM bounded timestamp windows, flattened SCD2 facts and
  lookup-change expansion. Defer joined values at or beyond the admitted high bound.
- Add deterministic half-open window fixtures and independent active-fact row checks.

- Add SI_SETUP, original reference seeds and SI_REFERENCE, plus Alpha, Beta and Gamma
  ingestion through normalized ODS, with independent source-row checks.
- Add bounded `--rejectable` generation. Negative durations pass source parsing and are
  rejected by business rules; incomplete records remain eligible for ODS.
- Read declared source secrets through the package task-secret API and controller/API FILE
  provider. Pin the merged package fixes through #325.
- Persist Kafka logs under the exact image data-volume mount. Disable implicit topic creation
  and require four partitions at bootstrap. An existing recreated topic with stale offsets
  requires an explicit, audited offset reset; never adopt its positions silently.

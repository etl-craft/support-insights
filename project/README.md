# Support Insights pipelines

The config CSVs define execution order. SQL files contain one read-only SELECT per managed
write; the maintenance files list their unmanaged Iceberg operations explicitly. Python
scripts only read sources and publish their declared landing batches.

Alpha/Beta run every 15 minutes and Gamma every five minutes, outside 02:00–03:00 UTC.
SI_DM runs every six hours over committed ODS windows; it has no client success gate.
SI_REFERENCE runs after seed deployment or detached from reference stewardship.

Each client keeps raw fields in PRS history, opens current-run CDC rows, replaces only its
PRE_ODS slice, then evaluates row rules. Only REJECT rows are excluded from ODS;
INCOMPLETE and REPORT rows remain eligible. Rules read this run's rows and the SQL consumers read this run's
committed flags. Business steward corrections carry the original source_id and business key,
with load_source=STEWARD and per-file upload attribution.

The source supplies customer types, not customer identities; the ODS therefore normalizes
interactions, agents, support areas and customer types. DM expands changed lookup entities to
all affected interaction keys before joining the latest committed ODS rows.

For a fresh cluster, follow the root [bootstrap walkthrough](../README.md#bootstrap-the-project).
An administrator sets the `support_team` EMAIL channel with `etl-craft --api ... alert-channel set`;
the ALERT tasks subscribe to their pipeline's FAILURE event. The walkthrough uses
`etl-craft --api ... deploy --plan` and `deploy` before SI_SETUP with column contracts
and again after SI_SETUP with seeds. If project migrations are added, the
administrator applies them on the controller's host. The source column contracts include
engine provenance because refresh validates the entire physical source shape.
[Alerts guide](https://docs.etl-craft.dev/dev/guides/alerts/) · [Remote CLI guide](https://docs.etl-craft.dev/dev/guides/remote-cli/)

`tests/fixtures/generator-records.json` captures one valid output of each retained generator
at 2026-11-04 12:00:00 UTC, random seed 15, business key 9000 (assigned to isolate this fixture from random batches), with the first source-specific agent, support area and customer type from the original DS inserts.
The fixture also contains a parseable negative-duration REJECT row (9001) and a missing-agent
INCOMPLETE row (9002). The live check asserts all three reach PRE_ODS, and only the reject
is absent from ODS.
`tests/pipeline_oracle.py` computes the expected business row from these source fields using
Python alone; it imports no package code and reads no project SQL. Live tests in
`tests/test_pipeline_rows.py` compare scoped target rows after the corresponding pipeline run.
`SI_ORACLE_INPUTS` names the captured input manifest and `SI_TRINO_HOST`/`SI_TRINO_PORT` select
the warehouse connection. The full acceptance runner and mixed-quality cases remain S8.F/H.

The DS seeds reproduce `infra/sql/13_ds_schema_tables_inserts.sql` from
`venkatcg00/Supports-Insights-Docker` at `ed13f16c34252109ee87241c383cff361a00336f`:
3 sources and 30 rows in each stewarded lookup. The source INSERT order supplies their
original SERIAL identities. Source-specific names and codes remain unchanged.

Stewarded seed tables declare a nullable `upload_id`, omitted from `data.csv` and initially NULL; it is provenance
metadata for the first upload, not an additional source business value. All original DS
business fields, records and identities are checked against the legacy inserts.

Each generator accepts repeatable `--scenario NAME` selections. For example, run
`python generators/client_beta_data_generator.py --scenario reject_negative_duration`.
See [Scenarios](../README.md#scenarios) for the mixed batch, expected flags and follow-up deliveries.

## Maintenance window

SI_EVENT_MAINTENANCE expires `lnd.gamma_object_events` snapshots older than one hour, every
hour at :40, without draining writers. Expiry changes only table metadata. Each Gamma generator run
uploads its rows as several small objects (about 45 an hour), and the webhook commits one
row per object, so a day of snapshots made loading the table outrun the
Gamma wait's 30-second query limit. Its script lowers Trino's one-day minimum retention for its
own session only.

Client schedules skip 02:00–03:00 UTC. Before 02:00, pause each client definition with
`etl-craft pause --pipeline-code SI_CLIENT_ALPHA --reason 'Iceberg maintenance'` (and Beta,
Gamma), then hold each active run with
`etl-craft hold --pipeline-code SI_CLIENT_GAMMA --run-id <id> --reason 'Iceberg maintenance'`.
Hold waiting Gamma runs too: an arriving object must not admit ingestion during maintenance.
Pause new business stewardship/DM admission and hold their active writer runs as well.
Wait for already running write attempts to finish before SI_MAINTENANCE starts. A schedule
skip does not drain writers. Keep holds if draining misses the window; do not overlap writes
with maintenance.

After successful maintenance, release each exact held run using
`etl-craft release --pipeline-code <pipeline> --run-id <id> --reason 'Maintenance complete'`,
then `etl-craft resume --pipeline-code <scheduled-pipeline> --then wait
--reason 'Maintenance complete'` for each paused scheduled definition. Resume the unscheduled
business steward definition without `--then`. Release and resume control different scopes. Gamma retains its original
55-minute event deadline while held; an expired no-signal wait ends SKIPPED and sends no
failure alert. The deployment runner that automates this sequence remains S8.E.

The Iceberg REST fixture uses one JDBC catalog connection (`CATALOG_CLIENTS=1`) for its
SQLite metadata database, WAL mode and a bounded 30-second busy timeout. This serializes
catalog database access while agent tasks and lake I/O remain concurrent. A larger catalog
backend belongs to a different deployment design.

The controller and both UI copies read their host configuration under the shared project
PVC mount. Its `uploads/` and `processed_uploads/` directories therefore support atomic
rename within one mount. Upload receipts survive pod replacement, and every API copy can serve the
exact receipt to an admitted agent. Ingestion scripts read their source credentials from
their environment. The ingestion agents receive those variables from
`etl-craft-source-credentials`. The demo operator rotates the source accounts and
refreshes that Kubernetes Secret through bootstrap.

## Scheduled mart windows

SI_DM runs at 00:00, 06:00, 12:00 and 18:00 UTC, independently of fresh client runs.
Its SCD2 SELECT uses the package's admitted half-open timestamp window. Interaction and
agent/customer-type/support-area changes expand affected fact keys. Every joined ODS stamp
must be below the high bound; later values wait for their matching window. Source run/task
IDs are provenance, never the cursor. Unchanged facts open no new SCD2 version.

SI_DM lists the three client writers and SI_STEWARD_BUSINESS in WATERMARK_SOURCE_PIPELINES.
There is no client freshness dependency.

Run `tests/test_dm_windows.py` with DuckDB installed for small SQL fixtures: inclusive low,
exclusive high, empty windows, lookup-only changes and future joined values deferred to the
next window. It reads the real project SELECT but computes expected rows independently.
After a completed matching live DM window, set SI_DM_INPUTS to the captured source fixture
with source_runs containing the exact client/CDC task-run IDs, and run
`tests/test_dm_rows.py` against Trino. Full concurrent-writer acceptance remains S8.F.

## Steward files

Four unscheduled pipelines accept pipe-delimited CSV files: SI_STEWARD_DS_AGENTS,
SI_STEWARD_DS_CUSTOMER_TYPES, SI_STEWARD_DS_SUPPORT_AREAS and SI_STEWARD_BUSINESS.
Their own validators require the declared header and unique keys, check BIGINT/BOOLEAN/
UTC timestamp shapes, and permit an optional LOCKED column. Numeric/timestamp CSV cells
must contain values of their declared types; there is no special NULL marker. Negative
integer durations remain valid typed input and reach the REJECT rules. Bool fields use the
package reader; empty LOCKED means the default human lock behavior.

Each landing row carries its receipt's UPLOAD_ID, with no actor columns. The business chain
selects it through PRS, CDC and PRE_ODS to ODS; managed merges bind each uploader and stamp
CREATED_BY/UPDATED_BY per row. Only REJECT keys are excluded. LOCKED=false releases the
uploaded key's existing locks through the documented human-upload path.

The fixtures in tests/fixtures/steward correct the existing source rows (Alpha/Beta key 9000)
and original reference keys. Restore files return those values and release locks after the
checks, preserving reference seed contents. Two USER uploads queued behind a held validation
run enter one following run; each keeps its own identity. The controlled blocker deliberately
has a bad header and ends FAILED with an alert, as does the upload-free REQUIRE_UPLOADS check.
Those expected failures remain in audit. Repeating the same file bytes is refused; resume the
recorded run/files for a retry instead of inventing new upload identities.

Maintenance is unmanaged SQL_SCRIPT. Its nine files name all 31 registered lake tables plus
the Gamma signal table, with optimize, expire_snapshots and remove_orphan_files once each.
RETRY_ON=NONE prevents automatic repetition of partially committed scripts. Trino's ALTER
TABLE EXECUTE syntax is opaque to the generic lineage parser, so validate emits parser
messages but does not infer the managed-target overlap warning. The independent inventory
check and operator pause/hold/drain procedure are required regardless of warning availability.
The full snapshot-retention acceptance remains S8.H.

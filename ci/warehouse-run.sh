#!/bin/sh
# S8.L: one sequential acceptance run of Support Insights on one warehouse, then teardown.
#   sh ci/warehouse-run.sh postgres|duckdb|snowflake_iceberg|databricks_iceberg [VERSION]
# It builds the images for VERSION (default: the newest etl-craft on PyPI), brings up
# infra/compose on a fresh Engine DB and warehouse, bootstraps the project as up.sh does, delivers
# the fixed batches, runs every S8.F check and S8.H coverage and run-control check, and removes
# the stack and its volumes. Results go to .state/compose-<warehouse>/results; with SI_EVIDENCE
# (an https link to the uploaded results) it also writes the release manifest there.
# A cloud warehouse is SI_WAREHOUSE_URL, with SI_ENGINE_URL a database on that platform's managed
# PostgreSQL. On Snowflake the Engine DB is there from the start. Lakebase is far from this machine,
# so on Databricks the Engine DB moves there for the last checks, which read its audit tables inside
# the warehouse. etl-craft copies no audit tables on either: the platform shares them (ci/hosted.py).
# The run creates its schemas in both databases, refuses to start when they are there, and drops
# them at the end.
# The k3d demo must be down: the workstation cannot hold both. SI_KEEP=1 leaves everything up.
set -eu
warehouse=${1:-}
case "$warehouse" in
  postgres|duckdb) drivers=trino,duckdb ;;
  snowflake_iceberg|databricks_iceberg) drivers=${warehouse%_iceberg} ;;
  *) echo 'Usage: sh ci/warehouse-run.sh postgres|duckdb|snowflake_iceberg|databricks_iceberg [VERSION]' >&2
     exit 2 ;;
esac
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
if docker ps --format '{{.Names}}' | grep -q '^k3d-support-insights-server'; then
  echo 'the k3d demo cluster support-insights is running; stop it first (k3d cluster stop support-insights)' >&2
  exit 1
fi
version=${2:-$(uv run --no-project --with packaging python ci/pypi-version.py)}
state="$root/.state/compose-$warehouse"
umask 077
rm -rf "$state"
mkdir -p "$state/results/checks" "$state/results/scenarios" "$state/results/logs"
started=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
export SI_RUNTIME=compose SI_WAREHOUSE="$warehouse" SI_VERSION="$version" SI_STATE="$state"
lakebase=
case "$warehouse" in
  *_iceberg) : "${SI_ENGINE_URL:?set it to a database on the managed PostgreSQL of the cloud platform}" ;;
esac
if [ "$warehouse" = databricks_iceberg ]; then
  lakebase=$SI_ENGINE_URL
  unset SI_ENGINE_URL
fi
export COMPOSE_PROJECT_NAME="si-$warehouse" COMPOSE_ENV_FILES="$state/env"
export COMPOSE_PROFILES="$warehouse"
[ -n "${SI_ENGINE_URL:-}" ] || COMPOSE_PROFILES="$warehouse,engine"
port=${SI_UI_PORT:-18080}
compose="docker compose --project-directory $root -f $root/infra/compose/compose.yml"

secret() { openssl rand -hex 24; }
{
  printf 'SI_UI_PORT=%s\n' "$port"
  printf 'LAKE_ACCESS_KEY_ID=si-lake-%s\n' "$(openssl rand -hex 4)"
  printf 'LAKE_SECRET_ACCESS_KEY=%s\n' "$(secret)"
  printf 'PRIVACY_HMAC=%s\n' "$(openssl rand -hex 32)"
  printf 'MONGO_READER_USER=si-alpha-read-%s\n' "$(openssl rand -hex 4)"
  printf 'MONGO_READER_PASSWORD=%s\n' "$(secret)"
  printf 'GAMMA_READER_USER=si-gamma-read-%s\n' "$(openssl rand -hex 4)"
  printf 'GAMMA_READER_PASSWORD=%s\n' "$(secret)"
} > "$state/env"
value() { sed -n "s/^$1=//p" "$state/env"; }
uv run --no-project --with pyyaml python ci/compose_connector.py "$warehouse" "$state"
# The connectors name variables, never values; the containers' user (10001) reads them.
chmod 644 "$state/craft-connector.yml" "$state/bootstrap.yml"
if [ -n "$lakebase" ]; then
  mkdir "$state/lakebase"
  SI_ENGINE_URL=$lakebase uv run --no-project --with pyyaml python ci/compose_connector.py "$warehouse" "$state/lakebase"
fi
# The databases outside the stack; check and drop also reach the Lakebase the Engine DB moves to.
hosted() {
  files=$COMPOSE_ENV_FILES engine=${SI_ENGINE_URL:+1}
  case "$1" in
    check|drop) [ -z "$lakebase" ] || { files="$state/env,$state/lakebase/env"; engine=1; } ;;
  esac
  COMPOSE_ENV_FILES=$files $compose run --rm -T --no-deps --entrypoint python -e SI_ENGINE_HOSTED="$engine" \
    controller /checks/ci/hosted.py "$1" < "infra/compose/warehouse.$warehouse.sql"
}

teardown() {
  status=$?
  if [ "${SI_KEEP:-}" = 1 ]; then
    echo "SI_KEEP=1: the stack stays up; remove it with: COMPOSE_PROJECT_NAME=si-$warehouse $compose down -v" >&2
    [ -z "${created:-}" ] || echo "and what it created outside the stack, as ci/hosted.py drop does" >&2
  else
    $compose logs --no-color > "$state/results/logs/compose.log" 2>&1 || true
    if [ -n "${created:-}" ]; then
      # Nothing may still be writing to the schemas that go.
      $compose stop controller ui generator $agents > /dev/null 2>&1 || true
      hosted drop || echo 'what the run created outside the stack is still there; drop it yourself (ci/hosted.py)' >&2
    fi
    $compose down -v --remove-orphans > /dev/null 2>&1 || true
  fi
  exit "$status"
}
agents='agent-ingestion-01 agent-ingestion-02 agent-warehouse-01 agent-warehouse-02 agent-warehouse-03'
trap teardown EXIT INT TERM

echo "== images for etl-craft $version"
sh infra/bootstrap/build.sh "$version" "$drivers"
EXTRAS=duckdb sh ci/install.sh "$root/.state/cli-compose" "$version"
mkdir -p "$state/tls"
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$state/tls/tls.key" -out "$state/tls/tls.crt" -days 2 \
  -subj /CN=proxy -addext 'subjectAltName=DNS:proxy' -addext 'basicConstraints=critical,CA:TRUE' 2> /dev/null
# nginx reads the key as root; the agents (10001) read the certificate.
chmod 755 "$state/tls"
chmod 644 "$state/tls/tls.crt" "$state/tls/tls.key"

echo "== services"
$compose up -d --wait minio-lake minio-gamma mongodb kafka mailpit
# etl-craft creates PostgreSQL schemas never; the deployment does.
if [ -z "${SI_ENGINE_URL:-}" ]; then
  $compose up -d --wait engine
  $compose exec -T engine psql -X -q -U etl_craft -d etl_craft -c "CREATE SCHEMA IF NOT EXISTS etl_craft"
fi
case "$warehouse" in
  postgres)
    $compose up -d --wait warehouse
    $compose exec -T warehouse psql -X -q -v ON_ERROR_STOP=1 -U etl_craft -d support_insights \
      < infra/compose/warehouse.postgres.sql ;;
  duckdb)
    $compose run --rm -T --entrypoint python controller -c \
      'import sys, duckdb; c = duckdb.connect("/warehouse/support_insights.duckdb"); c.execute(sys.stdin.read()); c.close()' \
      < infra/compose/warehouse.duckdb.sql ;;
esac
hosted check
created=1
hosted create
$compose exec -T minio-lake sh -ec '
  mc alias set lake http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" > /dev/null
  for bucket in bundles logs; do mc mb --ignore-existing lake/$bucket > /dev/null; done
'
printf '%s\n%s\n' "$(value GAMMA_READER_USER)" "$(value GAMMA_READER_PASSWORD)" | $compose exec -T minio-gamma sh -ec '
  read -r username
  read -r password
  mc alias set gamma http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" > /dev/null
  mc mb --ignore-existing gamma/gamma > /dev/null
  mc event add gamma/gamma arn:minio:sqs::GAMMA:webhook --event put --suffix .csv.gz > /dev/null
  printf "%s\n" "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\"],\"Resource\":[\"arn:aws:s3:::gamma/*\"]}]}" |
    mc admin policy create gamma "$username" /dev/stdin > /dev/null
  mc admin user add gamma "$username" "$password" > /dev/null
  mc admin policy attach gamma "$username" --user "$username" > /dev/null
'
printf '%s\n%s\n' "$(value MONGO_READER_USER)" "$(value MONGO_READER_PASSWORD)" | $compose exec -T mongodb sh -ec '
  read -r ALPHA_READER_USER
  read -r ALPHA_READER_PASSWORD
  export ALPHA_READER_USER ALPHA_READER_PASSWORD
  mongosh --quiet --username "$MONGO_INITDB_ROOT_USERNAME" --password "$MONGO_INITDB_ROOT_PASSWORD" \
    --authenticationDatabase admin --eval "
      db.getSiblingDB(\"support_insights\").support.createIndex({created_at: 1}, {expireAfterSeconds: 172800});
      db.getSiblingDB(\"admin\").createUser({user: process.env.ALPHA_READER_USER,
        pwd: process.env.ALPHA_READER_PASSWORD, roles: [{role: \"read\", db: \"support_insights\"}]});
    " > /dev/null
'
$compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create \
  --if-not-exists --topic client-beta --partitions 4 --replication-factor 1 --config retention.ms=86400000 \
  --config retention.bytes=268435456 --config segment.bytes=16777216 > /dev/null
$compose up -d --wait generator

echo "== Engine DB, admin, project, pools and tokens"
openssl rand -hex 16 > "$state/admin-password"
$compose run --rm -T --entrypoint sh -v "$state/bootstrap.yml:/state/bootstrap.yml:ro" controller -ec '
  admin="env -u ETL_CRAFT_TOKEN etl-craft --config /state/bootstrap.yml"
  read -r password
  printf "%s" "$password" | $admin setup --admin-name admin --password-stdin > /dev/null
  printf "%s" "$password" | $admin login --name admin --password-stdin > /dev/null
  $admin --yes project add --project support_insights --environment-type PROD \
    --environment-name "Support Insights PROD" --governance STRICT --reason "S8.L compose run" > /dev/null
  $admin pool add --name ingestion --reason "S8.L compose run" > /dev/null
  $admin pool add --name warehouse --reason "S8.L compose run" > /dev/null
  printf "HOST_TOKEN=%s\n" "$($admin token create --name demo-host --role admin)"
  for agent in ingestion-01 ingestion-02 warehouse-01 warehouse-02 warehouse-03; do
    name=$(printf "%s" "$agent" | tr a-z- A-Z_)
    printf "AGENT_%s_TOKEN=%s\n" "$name" "$($admin token create --name "demo-$agent" --role agent --pool "${agent%-*}")"
  done
' < "$state/admin-password" >> "$state/env"

echo "== controller, UI and agents"
$compose up -d --wait ui controller proxy $agents

PATH="$root/.state/cli-compose/venv/bin:$PATH"
ETL_CRAFT_TOKEN=$(value HOST_TOKEN)
ETL_CRAFT_CLI="etl-craft --api http://localhost:$port --project support_insights --yes"
export PATH ETL_CRAFT_TOKEN ETL_CRAFT_CLI
# The host CLI reads the deployed connector too, as up.sh's does.
ETL_CRAFT_PROFILE=prod ALLOWED_AUTO_RESTARTS=NONE
LAKE_PROD_ACCESS_KEY_ID=$(value LAKE_ACCESS_KEY_ID) LAKE_PROD_SECRET_ACCESS_KEY=$(value LAKE_SECRET_ACCESS_KEY)
export ETL_CRAFT_PROFILE ALLOWED_AUTO_RESTARTS LAKE_PROD_ACCESS_KEY_ID LAKE_PROD_SECRET_ACCESS_KEY
cli=$ETL_CRAFT_CLI
finish() {
  id=$($cli run --pipeline-code "$1" --init-only --run-key "$2" --reason 'S8.L compose run' 2>&1 |
    sed -n 's/^run_id=\([0-9]*\).*/\1/p')
  [ -n "$id" ] || { echo "$1: no run id for run key $2" >&2; exit 1; }
  python3 ci/await_run.py "$1" --run-id "$id"
}
# The deployed project is this checkout's, with the compose run's connector.
deploy() {
  folder="$state/deploy-$1"
  mkdir -p "$folder"
  cp "$state/craft-connector.yml" "$folder/"
  shift
  for part in "$@"; do cp -R "project/$part" "$folder/"; done
  $cli deploy --project-dir "$folder"
}

echo "== project bootstrap"
$cli alert-channel set --project support_insights --name support_team --kind EMAIL \
  --recipients on-call@example.test --reason 'S8.L compose run'
deploy setup config python_scripts sql_scripts validation_scripts
finish SI_SETUP bootstrap-setup
deploy all config python_scripts sql_scripts validation_scripts seeds
finish SI_REFERENCE bootstrap-reference
# The shell value wins over the env file in compose, so set it here for the recreated services.
ALLOWED_AUTO_RESTARTS='SCHEDULE|ALWAYS'
$compose up -d --wait ui controller
$cli lineage --re-parse > /dev/null
$cli generate-docs --with-warehouse
$cli run --pipeline-code SI_CLIENT_GAMMA --init-only --run-key bootstrap-gamma \
  --reason 'S8.L compose run: Gamma restarts itself from here'

echo "== fixed batches"
for client in alpha beta gamma; do
  $compose exec -T generator python "generators/client_${client}_data_generator.py" 1000
done
since=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
for pipeline in SI_CLIENT_ALPHA SI_CLIENT_BETA; do
  python3 ci/await_run.py "$pipeline" --after "$since"
done
python3 ci/await_run.py SI_CLIENT_GAMMA --ended-after "$since"
finish SI_DM "compose-dm-$warehouse"
# The reports read the audit tables inside the warehouse.
case "$warehouse" in
  *_iceberg) hosted share ;;
  *) $cli clone > /dev/null ;;
esac
finish SI_VIEWS "compose-views-$warehouse"
finish SI_MAINTENANCE "compose-maintenance-$warehouse"
finish SI_EVENT_MAINTENANCE "compose-event-maintenance-$warehouse"

failed=0
check() {
  python3 ci/acceptance.py "$state/results" --since "$started" --target disposable "$@" || failed=1
  ETL_CRAFT_CLI="etl-craft --api http://localhost:$port --project support_insights" \
    python3 ci/coverage_checks.py "$state/results" --since "$started" "$@" || failed=1
}
echo "== checks"
check ${lakebase:+--audit skip}
python3 ci/operations_checks.py "$state/results" --target disposable || failed=1
python3 ci/collect_logs.py "$state/results/logs" || failed=1
if [ -n "$lakebase" ]; then
  echo "== the Engine DB moves to Lakebase"
  $compose stop controller ui generator $agents
  sed -n "s/^ENGINE_[A-Z_]*='\(jdbc:\)*\(.*\)'$/\2/p" "$state/lakebase/env" | $compose exec -T engine sh -ec '
    read -r url
    read -r PGUSER
    read -r PGPASSWORD
    pg_dump --format=custom --schema=etl_craft --file=/tmp/engine.dump -U etl_craft etl_craft
    export PGUSER PGPASSWORD
    pg_restore --dbname="$url" --jobs=4 --no-owner --no-acl --exit-on-error /tmp/engine.dump
  '
  cp "$state/lakebase/craft-connector.yml" "$state/craft-connector.yml"
  SI_ENGINE_URL=$lakebase COMPOSE_ENV_FILES="$state/env,$state/lakebase/env" # the last value of a name wins
  export SI_ENGINE_URL
  # The agents stay down: these checks only read.
  $compose up -d --wait ui controller proxy
  hosted share
  check --audit only
fi
if [ -n "${SI_EVIDENCE:-}" ]; then
  wheel=$(uv run --no-project python -c "
import json, sys, urllib.request
files = json.load(urllib.request.urlopen('https://pypi.org/pypi/etl-craft/$version/json'))['urls']
print(next(f['digests']['sha256'] for f in files if f['filename'].endswith('.whl')))")
  python3 ci/manifest.py "$state/results" --wheel-sha256 "$wheel" --started-at "$started" \
    --evidence "$SI_EVIDENCE" --warehouse "$warehouse" --out "$state/results/manifest.json"
fi
echo "== $warehouse: $( [ "$failed" = 0 ] && echo passed || echo failed ); results in $state/results"
exit "$failed"

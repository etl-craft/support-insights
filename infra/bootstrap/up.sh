#!/bin/sh
# Bring the whole demo up on a workstation with no cluster, without prompts: the cluster, images,
# services, sources, warehouse, TLS, the Engine DB admin, tokens and agents, then the project
# (setup tables, seeds, reference copies) with schedules enabled. It runs the README's steps.
set -eu
umask 077
api=http://localhost:8080
export ALLOWED_AUTO_RESTARTS=NONE ETL_CRAFT_PROFILE=prod
mkdir -p .state
# A rebuild retains the saved host and source credentials.
if [ -f .state/engine.env ]; then
  : "${LAKE_PROD_ACCESS_KEY_ID:=$(sed -n 's/^LAKE_PROD_ACCESS_KEY_ID=//p' .state/engine.env)}"
  : "${LAKE_PROD_SECRET_ACCESS_KEY:=$(sed -n 's/^LAKE_PROD_SECRET_ACCESS_KEY=//p' .state/engine.env)}"
fi
: "${LAKE_PROD_ACCESS_KEY_ID:?set the lake access key ID}"
: "${LAKE_PROD_SECRET_ACCESS_KEY:?set the lake secret access key}"
export LAKE_PROD_ACCESS_KEY_ID LAKE_PROD_SECRET_ACCESS_KEY
mode=${1:-}
case "$mode" in
  ''|--fresh)
    version=$(uv run --no-project --with packaging python ci/pypi-version.py)
    SI_SHARED_CLI=1 ci/install.sh "$PWD/.state/cli" "$version"
    sh infra/bootstrap/build.sh "$version"
    if [ "$mode" = --fresh ]; then
      k3d cluster delete support-insights
    fi
    ;;
  --candidate-images-ready) version=$2 ;;
  *) echo 'Usage: sh infra/bootstrap/up.sh [--fresh]' >&2; exit 2 ;;
esac
sh infra/bootstrap/cluster.sh
export KUBECONFIG="$PWD/.state/kubeconfig"
sh infra/bootstrap/import.sh "$version"
services=$(sh infra/bootstrap/render.sh "$version" services)
printf '%s\n' "$services" | kubectl apply -f -
sh infra/bootstrap/sources.sh
sh infra/bootstrap/warehouse.sh
sh infra/bootstrap/tls.sh
sh infra/bootstrap/configure.sh
admin_manifest=$(sh infra/bootstrap/render.sh "$version" admin)
printf '%s\n' "$admin_manifest" | kubectl apply -f -
kubectl wait --for=condition=Ready pod/craft-admin --timeout=120s
# The admin pod signs in as admin: the saved host token in its environment is registered again only
# by enroll.sh, so its commands run without it.
admin="kubectl exec -i craft-admin -- env -u ETL_CRAFT_TOKEN etl-craft"
# The admin and project are provisioned before the project's connector can select it.
kubectl exec craft-admin -- sh -c 'sed "/^  Project:/d" /project/craft-connector.yml > /project/bootstrap.yml'
bootstrap_admin="$admin --config /project/bootstrap.yml"
[ -s .state/admin-password ] || openssl rand -hex 16 | tr -d '\n' > .state/admin-password
$bootstrap_admin setup --admin-name admin --password-stdin < .state/admin-password
$bootstrap_admin login --name admin --password-stdin < .state/admin-password
$bootstrap_admin --yes project add --project support_insights --environment-type PROD \
  --environment-name 'Support Insights PROD' --governance STRICT --reason 'Demo bootstrap'
$bootstrap_admin pool add --name ingestion --reason 'Demo ingestion capacity'
$bootstrap_admin pool add --name warehouse --reason 'Demo warehouse capacity'
sh infra/bootstrap/enroll.sh
if [ -s .state/sso-domain.txt ]; then
  sh infra/bootstrap/sso.sh --saved
fi
manifest=$(sh infra/bootstrap/render.sh "$version" all)
printf '%s\n' "$manifest" | kubectl apply -f -
for deployment in $(kubectl get deployment -o name); do
  kubectl rollout status "$deployment" --timeout=300s
done

PATH="$PWD/.state/cli/venv/bin:$PATH"
ETL_CRAFT_TOKEN=$(cat .state/host-token)
export PATH ETL_CRAFT_TOKEN
cli="etl-craft --api $api --project support_insights --yes"

export ETL_CRAFT_CLI="$cli"
# Start one run with an exact key and wait for it to end SUCCESS; anything else stops the bootstrap.
finish() {
  id=$($cli run --pipeline-code "$1" --init-only --run-key "$2" --reason 'Demo bootstrap' 2>&1 |
    sed -n 's/^run_id=\([0-9]*\).*/\1/p')
  [ -n "$id" ] || { echo "$1: no run id for run key $2" >&2; exit 1; }
  python3 ci/await_run.py "$1" --run-id "$id"
}

$cli alert-channel set --project support_insights --name support_team --kind EMAIL \
  --recipients on-call@example.test --reason 'Demo failure alerts'
bootstrap_project=$(mktemp -d)
cp project/craft-connector.yml "$bootstrap_project/"
cp -R project/config project/python_scripts project/sql_scripts project/validation_scripts "$bootstrap_project/"
$cli deploy --project-dir "$bootstrap_project"
rm -rf "$bootstrap_project"
finish SI_SETUP bootstrap-setup
$cli deploy --project-dir project
finish SI_REFERENCE bootstrap-reference

kubectl patch configmap support-insights-environment --type merge \
  -p '{"data":{"ALLOWED_AUTO_RESTARTS":"SCHEDULE|ALWAYS"}}'
kubectl rollout restart deployment/etl-craft-controller deployment/etl-craft-ui
kubectl rollout status deployment/etl-craft-controller --timeout=300s
kubectl rollout status deployment/etl-craft-ui --timeout=300s
# Deploy and controller start build the catalog; once SI_SETUP and SI_REFERENCE created the
# warehouse tables, rebuild it with the warehouse comparison, as the deploy workflow does.
$cli lineage --re-parse > /dev/null
$cli generate-docs --with-warehouse
# Gamma has no schedule: each run starts the next (AUTO_RESTART_CONDITION), so start the first.
$cli run --pipeline-code SI_CLIENT_GAMMA --init-only --run-key bootstrap-gamma \
  --reason 'Demo bootstrap: Gamma restarts itself from here'
# Credentials outlive the cluster: the saved deploy token and the recorded demo users come back.
sh infra/bootstrap/deploy-token.sh
sh infra/bootstrap/demo-users.sh
$admin logout
kubectl delete pod craft-admin

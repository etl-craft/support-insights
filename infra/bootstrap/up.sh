#!/bin/sh
# Bring the whole demo up on a workstation with no cluster, without prompts: the cluster, images,
# services, sources, warehouse, TLS, the Engine DB admin, tokens and agents, then the project
# (setup tables, seeds, reference copies) with schedules enabled. It runs the README's steps.
#   ETL_CRAFT_WHEEL  install this candidate wheel instead of building one at ci/PACKAGE_COMMIT
set -eu
sh project/require-profile.sh
umask 077
api=http://localhost:8080
sh infra/bootstrap/cluster.sh
sh infra/bootstrap/build.sh
kubectl apply -f infra/kubernetes/services.yml
sh infra/bootstrap/sources.sh
sh infra/bootstrap/warehouse.sh
sh infra/bootstrap/tls.sh
sh infra/bootstrap/configure.sh
kubectl apply -f infra/bootstrap/admin.yml
kubectl wait --for=condition=Ready pod/craft-admin --timeout=120s
# The admin pod signs in as admin: the saved host token in its environment is registered again only
# by enroll.sh, so its commands run without it.
admin="kubectl exec -i craft-admin -- env -u ETL_CRAFT_TOKEN etl-craft"
[ -s .state/admin-password ] || openssl rand -hex 16 | tr -d '\n' > .state/admin-password
kubectl exec craft-admin -- sh -c "sed '/^  Project:/d' /project/craft-connector.yml > /state/bootstrap.yml"
$admin --config /state/bootstrap.yml setup --admin-name admin --password-stdin < .state/admin-password
$admin login --name admin --password-stdin < .state/admin-password
$admin project add --project support_insights --reason 'Demo bootstrap'
$admin pool add --name ingestion --reason 'Demo ingestion capacity'
$admin pool add --name warehouse --reason 'Demo warehouse capacity'
sh infra/bootstrap/enroll.sh
kubectl apply -k infra/kubernetes
for deployment in $(kubectl get deployment -o name); do
  kubectl rollout status "$deployment" --timeout=300s
done

ci/install.sh "$PWD/.state/cli"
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
  --recipients "$(python3 infra/bootstrap/render-profile.py --alert-recipient)" --reason 'Demo failure alerts'
bootstrap_project=$(mktemp -d)
cp project/craft-connector.yml "$bootstrap_project/"
cp -R project/config project/python_scripts project/sql_scripts project/validation_scripts "$bootstrap_project/"
$cli deploy --project-dir "$bootstrap_project"
rm -rf "$bootstrap_project"
finish SI_SETUP bootstrap-setup
$cli deploy --project-dir project
finish SI_REFERENCE bootstrap-reference

sed -i 's/Allowed_auto_restarts: NONE/Allowed_auto_restarts: SCHEDULE|ALWAYS/' .state/engine.yml .state/ui.yml
kubectl create configmap etl-craft-config --from-file=engine.yml=.state/engine.yml \
  --from-file=ui.yml=.state/ui.yml --from-file=agent.yml=.state/agent.yml \
  --from-literal=api-url=https://traefik.kube-system.svc --dry-run=client -o yaml | kubectl apply -f -
kubectl rollout restart deployment/etl-craft-controller deployment/etl-craft-ui
kubectl rollout status deployment/etl-craft-controller --timeout=300s
kubectl rollout status deployment/etl-craft-ui --timeout=300s
# The catalog shows its last build, and a new deployment has none: build it now that SI_SETUP and
# SI_REFERENCE created the warehouse tables, as the deploy workflow does after every change.
$cli lineage --re-parse > /dev/null
$cli generate-docs --with-warehouse
# Gamma has no schedule: each run starts the next (AUTO_RESTART_CONDITION), so start the first.
$cli run --pipeline-code SI_CLIENT_GAMMA --init-only --run-key bootstrap-gamma \
  --reason 'Demo bootstrap: Gamma restarts itself from here'
# Credentials outlive the cluster: the saved deploy token and the recorded demo users come back.
[ ! -s .state/github-deploy-token ] || sh infra/bootstrap/deploy-token.sh
sh infra/bootstrap/demo-users.sh
$admin logout
kubectl delete pod craft-admin

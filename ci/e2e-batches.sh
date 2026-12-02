#!/bin/sh
# Deliver one fixed 1,000-row batch per client, wait for each client's next run to end SUCCESS,
# then run SI_DM over them. Expects the CLI and token that up.sh leaves in .state.
set -eu
PATH="$PWD/.state/cli/venv/bin:$PATH"
ETL_CRAFT_TOKEN=$(cat .state/host-token)
ETL_CRAFT_CLI="etl-craft --api http://localhost:8080 --project support_insights --yes"
export PATH ETL_CRAFT_TOKEN ETL_CRAFT_CLI
for client in alpha beta gamma; do
  kubectl exec deploy/generator -- python "generators/client_${client}_data_generator.py" 1000
done
# Runs that start once every batch is delivered read them all.
since=$(date -u +%Y-%m-%dT%H:%M:%S+00:00)
for pipeline in SI_CLIENT_ALPHA SI_CLIENT_BETA; do
  python3 ci/await_run.py "$pipeline" --after "$since"
done
# Gamma always has a run waiting for the next delivery; the one that consumes this batch ends after it.
python3 ci/await_run.py SI_CLIENT_GAMMA --ended-after "$since"
id=$($ETL_CRAFT_CLI run --pipeline-code SI_DM --init-only --run-key "e2e-dm-${GITHUB_RUN_ID:-local}" \
  --reason 'Full-stack acceptance' 2>&1 | sed -n 's/^run_id=\([0-9]*\).*/\1/p')
python3 ci/await_run.py SI_DM --run-id "$id"
# The views read the mirrored audit tables: clone them, then publish the views.
$ETL_CRAFT_CLI clone > /dev/null
id=$($ETL_CRAFT_CLI run --pipeline-code SI_VIEWS --init-only --run-key "e2e-views-${GITHUB_RUN_ID:-local}" \
  --reason 'Full-stack acceptance' 2>&1 | sed -n 's/^run_id=\([0-9]*\).*/\1/p')
python3 ci/await_run.py SI_VIEWS --run-id "$id"

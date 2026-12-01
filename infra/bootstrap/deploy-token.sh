#!/bin/sh
# Issue the deploy workflow's developer token for this Engine DB into .state/github-deploy-token.
# A recreated cluster has a new Engine DB, so run this after up.sh, then store the token in the
# production environment:
#   gh secret set ETL_CRAFT_DEVELOPER_TOKEN --env production < .state/github-deploy-token
set -eu
umask 077
ETL_CRAFT_TOKEN=$(cat .state/host-token)
export ETL_CRAFT_TOKEN
cli=".state/cli/venv/bin/etl-craft --api http://localhost:8080"
$cli account add --name ci-deploy --kind SERVICE --role developer
$cli --project support_insights access grant --project support_insights --account ci-deploy \
  --role CAN_MANAGE --reason 'GitHub deploy workflow'
$cli token create --name ci-deploy --role developer | tr -d '\n' > .state/github-deploy-token
echo 'wrote .state/github-deploy-token; store it with gh secret set ETL_CRAFT_DEVELOPER_TOKEN --env production'

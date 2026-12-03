#!/bin/sh
# The deploy workflow's developer token. A saved .state/github-deploy-token is registered again,
# so a recreated cluster accepts the token GitHub already holds and up.sh runs this itself; without
# one, a new token is issued there, to be stored in the production environment once:
#   gh secret set ETL_CRAFT_DEVELOPER_TOKEN --env production < .state/github-deploy-token
set -eu
umask 077
ETL_CRAFT_TOKEN=$(cat .state/host-token)
export ETL_CRAFT_TOKEN
cli=".state/cli/venv/bin/etl-craft --api http://localhost:8080"
# Run a step; one already done (a rerun against the same Engine DB) is fine, anything else stops.
once() {
  if ! out=$("$@" 2>&1); then
    case "$out" in *already*) ;; *) echo "$out" >&2; exit 1 ;; esac
  fi
}
once $cli account add --name ci-deploy --kind SERVICE --role developer
once $cli --project support_insights access grant --project support_insights --account ci-deploy \
  --role CAN_MANAGE --reason 'GitHub deploy workflow'
if [ -s .state/github-deploy-token ]; then
  if ! out=$($cli token create --name ci-deploy --role developer --token-stdin \
      < .state/github-deploy-token 2>&1); then
    case "$out" in *"already registered"*) ;; *) echo "$out" >&2; exit 1 ;; esac
  fi
  echo 'registered the saved deploy token; the GitHub secret stays as it is'
else
  $cli token create --name ci-deploy --role developer | tr -d '\n' > .state/github-deploy-token
  echo 'wrote .state/github-deploy-token; store it with gh secret set ETL_CRAFT_DEVELOPER_TOKEN --env production'
fi

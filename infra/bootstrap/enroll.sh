#!/bin/sh
set -eu
umask 077
mkdir -p .state
chmod 700 .state
# As the signed-in admin: the saved host token in the pod's environment is not registered yet.
admin="kubectl exec -i craft-admin -- env -u ETL_CRAFT_TOKEN etl-craft"
# A saved token is registered again, so a new Engine DB accepts the value the agents, the host and
# CI already hold; on the same Engine DB it is already registered, which is fine.
register() {  # register NAME ROLE FILE [POOL]
  if out=$($admin token create --name "$1" --role "$2" \
      ${4:+--pool "$4"} --token-stdin < "$3" 2>&1); then
    return 0
  fi
  case "$out" in *"already registered"*) return 0 ;; esac
  echo "$1: $out" >&2
  exit 1
}
if [ -e .state/host-token ] && [ ! -s .state/host-token ]; then
  echo '.state/host-token is empty; expected a saved host token; remove it and enroll again' >&2
  exit 1
fi
if [ ! -e .state/host-token ]; then
  token=$($admin token create --name demo-host --role admin)
  printf %s "$token" > .state/host-token
else
  register demo-host admin .state/host-token
fi
for pool in ingestion warehouse; do
  if [ "$pool" = ingestion ]; then count=3; else count=9; fi
  for number in $(seq 1 "$count"); do
    suffix=$(printf '%02d' "$number")
    agent="agent-$pool-$suffix"
    file=".state/$agent-token"
    if [ -e "$file" ] && [ ! -s "$file" ]; then
      echo "$file is empty; expected a saved agent token; remove it and enroll again" >&2
      exit 1
    fi
    if [ ! -e "$file" ]; then
      token=$($admin token create --name "demo-$pool-$suffix" --role agent --pool "$pool")
      printf %s "$token" > "$file"
    else
      register "demo-$pool-$suffix" agent "$file" "$pool"
    fi
    kubectl create secret generic "etl-craft-$agent" --from-file="ETL_CRAFT_TOKEN=$file" --dry-run=client -o yaml | kubectl apply -f -
  done
done
sh infra/bootstrap/configure.sh

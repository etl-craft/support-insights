#!/bin/sh
# Update the demo to one exact version and apply the infrastructure on every deploy.
set -eu
version=$1
old_image=$(kubectl get deployment etl-craft-ui -o jsonpath='{.spec.template.spec.containers[0].image}')
old=${old_image##*:}
if [ "$old" != "$version" ]; then
  printf 'etl-craft %s -> %s: build, import, migrate, apply and roll\n' "$old" "$version"
  if [ "${2:-}" = --dry-run ]; then
    exit 0
  fi
  sh infra/bootstrap/build.sh "$version"
  sh infra/bootstrap/import.sh "$version"
  admin_manifest=$(sh infra/bootstrap/render.sh "$version" admin)
  replicas=$(kubectl get deployments -o json | jq -r '
    .items[] | select(.metadata.name | test("^(etl-craft-(controller|ui)|agent-)")) |
    [.metadata.name, .spec.replicas] | @tsv')
  quiesced=true
  cleanup() {
    kubectl delete pod craft-admin --ignore-not-found >/dev/null
    if [ "$quiesced" = true ]; then
      printf '%s\n' "$replicas" | while read -r deployment count; do
        kubectl scale "deployment/$deployment" --replicas="$count"
      done
    fi
  }
  trap cleanup EXIT
  for deployment in $(printf '%s\n' "$replicas" | cut -f1); do
    kubectl scale "deployment/$deployment" --replicas=0
    kubectl rollout status "deployment/$deployment" --timeout=300s
  done
  kubectl delete pod craft-admin --ignore-not-found
  printf '%s\n' "$admin_manifest" | kubectl apply -f -
  kubectl wait --for=condition=Ready pod/craft-admin --timeout=300s
  if ! kubectl exec craft-admin -- etl-craft --project support_insights migrate; then
    printf 'etl-craft %s -> %s: Engine DB migration refused. Every published etl-craft version upgrades in place, so this is an etl-craft defect: report it with the migration error above. The old version stays stopped; the Engine DB is unchanged.\n' "$old" "$version" >&2
    exit 1
  fi
  # The old binaries must stay stopped if applying the new manifests fails after migration.
  quiesced=false
elif [ "${2:-}" = --dry-run ]; then
  printf 'etl-craft %s: apply infrastructure and deploy project with existing images\n' "$version"
  exit 0
fi
manifest=$(sh infra/bootstrap/render.sh "$version" all)
printf '%s\n' "$manifest" | kubectl apply -f -
kubectl apply -f infra/kubernetes/system-resources.yml
kubectl apply -f infra/kubernetes/dex.yml
if [ "$old" != "$version" ]; then
  # Explicit scale-to-zero can survive apply when replicas were unchanged in the manifest.
  printf '%s\n' "$replicas" | while read -r deployment count; do
    kubectl scale "deployment/$deployment" --replicas="$count"
  done
  quiesced=false
fi
for deployment in $(kubectl get deployment -o name); do
  kubectl rollout status "$deployment" --timeout=300s
done
# Running the host CLI installer after rollout keeps service available if local tooling fails.
host_cli=${SI_HOST_CLI:-.state/cli}
if [ "$("$host_cli/venv/bin/etl-craft" --version 2>/dev/null || true)" != "etl-craft $version" ]; then
  SI_SHARED_CLI=1 ci/install.sh "$host_cli" "$version"
fi

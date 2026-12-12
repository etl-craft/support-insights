#!/bin/sh
set -eu
version=$1
case "$version" in ''|*[!0-9A-Za-z.+_-]*) echo 'Expected an exact Docker-compatible version' >&2; exit 2 ;; esac
manifest=$(case "$2" in
  all) kubectl kustomize infra/kubernetes ;;
  services)
    # Trino needs the catalog Service to be reachable while it creates the probe table.
    work=$(mktemp -d)
    trap 'unlink "$work/services.yml"; unlink "$work/kustomization.yaml"; rmdir "$work"' EXIT
    cp infra/kubernetes/services.yml "$work/services.yml"
    cat > "$work/kustomization.yaml" <<'YAML'
resources:
- services.yml
patches:
- target:
    kind: Deployment
    name: iceberg-rest
  patch: |-
    - op: remove
      path: /spec/template/spec/containers/0/livenessProbe
    - op: remove
      path: /spec/template/spec/containers/0/readinessProbe
YAML
    kubectl kustomize "$work"
    ;;
  admin) cat infra/bootstrap/admin.yml ;;
  *) exit 2 ;;
esac)
printf '%s\n' "$manifest" | sed -E "s/(image: support-insights-(project|ui|ingestion|generator)):release$/\1:$version/"

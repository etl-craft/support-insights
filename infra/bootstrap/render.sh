#!/bin/sh
set -eu
version=$1
case "$version" in ''|*[!0-9A-Za-z.+_-]*) echo 'Expected an exact Docker-compatible version' >&2; exit 2 ;; esac
manifest=$(case "$2" in
  all) kubectl kustomize infra/kubernetes ;;
  services) cat infra/kubernetes/services.yml ;;
  admin) cat infra/bootstrap/admin.yml ;;
  *) exit 2 ;;
esac)
printf '%s\n' "$manifest" | sed -E "s/(image: support-insights-(project|ui|ingestion|generator)):release$/\1:$version/"

#!/bin/sh
set -eu
# BuildKit only: without the buildx plugin Docker refuses instead of falling back to the legacy builder.
export DOCKER_BUILDKIT=1
version=$1
build_role() {
  image=$1 suffix=$2 extras=$3
  base="ghcr.io/etl-craft/etl-craft:$version$suffix"
  if ! docker pull "$base"; then
    base=python:3.11-slim-bookworm@sha256:94a8fee35252d06ab75856f15f12c7bae67b10e8a6da93c7fded82b2610926cd
  fi
  docker build -f infra/project.Dockerfile --build-arg "BASE_IMAGE=$base" \
    --build-arg "VERSION=$version" --build-arg "EXTRAS=$extras" -t "$image:$version" .
}
build_role support-insights-project '' trino,duckdb,aws,excel
build_role support-insights-ui -ui all,trino,duckdb,aws,excel
sh infra/bootstrap/build-extras.sh "$version"

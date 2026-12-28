#!/bin/sh
set -eu
# BuildKit only: without the buildx plugin Docker refuses instead of falling back to the legacy builder.
export DOCKER_BUILDKIT=1
version=$1
drivers=${2:-trino,duckdb} # the etl-craft extras of the warehouse the images run on
build_role() {
  image=$1 suffix=$2 extras=$3
  base="ghcr.io/etl-craft/etl-craft:$version$suffix"
  if ! docker pull "$base"; then
    base=python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
  fi
  docker build -f infra/project.Dockerfile --build-arg "BASE_IMAGE=$base" \
    --build-arg "VERSION=$version" --build-arg "EXTRAS=$extras" -t "$image:$version" .
}
build_role support-insights-project '' "$drivers,aws,excel"
build_role support-insights-ui -ui "all,$drivers,aws,excel"
sh infra/bootstrap/build-extras.sh "$version"

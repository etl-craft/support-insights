#!/bin/sh
set -eu
# BuildKit only: without the buildx plugin Docker refuses instead of falling back to the legacy builder.
export DOCKER_BUILDKIT=1
version=$1
docker build -f infra/ingestion.Dockerfile --build-arg "PROJECT_IMAGE=support-insights-project:$version" \
  -t "support-insights-ingestion:$version" .
docker build -f generators/Dockerfile -t "support-insights-generator:$version" .

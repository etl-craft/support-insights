#!/bin/sh
set -eu
version=$1
docker build -f infra/ingestion.Dockerfile --build-arg "PROJECT_IMAGE=support-insights-project:$version" \
  -t "support-insights-ingestion:$version" .
docker build -f generators/Dockerfile -t "support-insights-generator:$version" .

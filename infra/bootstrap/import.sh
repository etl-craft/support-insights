#!/bin/sh
set -eu
version=$1
k3d image import --mode direct -c support-insights \
  "support-insights-project:$version" "support-insights-ui:$version" \
  "support-insights-ingestion:$version" "support-insights-generator:$version"

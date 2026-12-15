#!/bin/sh
# Import the built role images into the cluster. Right after a build in the deploy job, the
# import's stream to the Docker socket can close ("use of closed network connection"); the same
# import succeeds moments later, so it is tried up to three times, 15 seconds apart.
set -eu
version=$1
for try in 1 2 3; do
  if k3d image import --mode direct -c support-insights \
    "support-insights-project:$version" "support-insights-ui:$version" \
    "support-insights-ingestion:$version" "support-insights-generator:$version"; then
    exit 0
  fi
  [ "$try" = 3 ] || { echo "image import try $try of 3 failed; retrying in 15 s" >&2; sleep 15; }
done
echo "image import failed 3 times; check the Docker socket and the k3d cluster" >&2
exit 1

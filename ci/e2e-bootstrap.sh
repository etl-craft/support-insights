#!/bin/sh
# This separate path installs the verified candidate only on the disposable evidence runner.
set -eu
# BuildKit only: without the buildx plugin Docker refuses instead of falling back to the legacy builder.
export DOCKER_BUILDKIT=1
wheel=$1
folder=$(dirname "$wheel")
uv venv --quiet .state/cli/venv
uv pip install --quiet --python .state/cli/venv/bin/python "etl-craft[aws] @ file://$wheel"
version=$(.state/cli/venv/bin/python -c 'from importlib.metadata import version; print(version("etl-craft"))')
docker build -f ci/candidate.Dockerfile --build-context "candidate=$folder" --build-arg EXTRAS=trino,aws,excel \
    -t "support-insights-project:$version" .
docker build -f ci/candidate.Dockerfile --build-context "candidate=$folder" --build-arg EXTRAS=all,trino,aws,excel \
    -t "support-insights-ui:$version" .
sh infra/bootstrap/build-extras.sh "$version"
sh infra/bootstrap/up.sh --candidate-images-ready "$version"

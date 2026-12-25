#!/bin/sh
# Replace the demo's self-hosted runner with one that drives this host's Docker, so e2e.yml can
# recreate the cluster. Run from the repository with a registration token on stdin:
#   gh api -X POST repos/etl-craft/support-insights/actions/runners/registration-token --jq .token |
#     sh infra/bootstrap/runner.sh
# The Docker socket makes the runner root on this machine. It takes only this repository's
# deploy.yml and e2e.yml jobs, which never run on pull_request and wait for a production reviewer.
# Docker resolves bind mounts on the host, so the work folder and this checkout's .state are
# mounted at their host paths; e2e.yml links .state there, keeping your tokens current.
set -eu
# BuildKit only: without the buildx plugin Docker refuses instead of falling back to the legacy builder.
export DOCKER_BUILDKIT=1
token=$(cat)
[ -n "$token" ] || { echo 'expected a runner registration token on stdin' >&2; exit 1; }
work="$HOME/.cache/support-insights-runner"
state="$PWD/.state"
mkdir -p "$work" "$state"
docker build -t support-insights-runner infra/runner
docker rm -f si-runner > /dev/null 2>&1 || true
docker run -d --name si-runner --restart unless-stopped --network host \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$work:$work" -v "$state:$state" -v si-runner-data:/runner/data \
  -e RUNNER_WORKDIR="$work" -e SI_STATE="$state" -e SI_OWNER="$(id -u):$(id -g)" \
  -e REPO_URL=https://github.com/etl-craft/support-insights -e RUNNER_NAME=si-runner \
  -e RUNNER_LABELS=support-insights -e RUNNER_SCOPE=repo -e RUNNER_REPLACE_EXISTING=true \
  -e CONFIGURED_ACTIONS_RUNNER_FILES_DIR=/runner/data -e DISABLE_AUTOMATIC_DEREGISTRATION=true \
  -e RUNNER_TOKEN="$token" support-insights-runner > /dev/null
echo 'si-runner started; check it is Idle under Settings > Actions > Runners'

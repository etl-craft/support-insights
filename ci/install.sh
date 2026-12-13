#!/bin/sh
# Install an exact PyPI release into WORK/venv.
set -eu
work=$1
version=${2:-$(uv run --no-project --with packaging python ci/pypi-version.py)}
extras=${EXTRAS:-aws}
mkdir -p "$work"
work=$(cd "$work" && pwd -P)
if [ "${SI_SHARED_CLI:-}" = 1 ]; then
  # Both the host and the self-hosted runner mount this directory at the same path.
  export UV_PYTHON_INSTALL_DIR="$work/python"
  uv python install --quiet 3.13
  interpreter=$(uv python find --managed-python 3.13)
  if [ "$(readlink -f "$work/venv/bin/python" 2>/dev/null || true)" != "$(readlink -f "$interpreter")" ]; then
    uv venv --quiet --clear --python "$interpreter" "$work/venv"
  fi
elif [ ! -x "$work/venv/bin/python" ]; then
  uv venv --quiet --python /usr/bin/python3 "$work/venv"
fi
uv pip install --quiet --refresh-package etl-craft --python "$work/venv/bin/python" \
  --default-index https://pypi.org/simple \
  "etl-craft${extras:+[$extras]}==$version"
"$work/venv/bin/etl-craft" --version

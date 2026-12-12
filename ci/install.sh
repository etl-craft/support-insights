#!/bin/sh
# Install an exact PyPI release into WORK/venv.
set -eu
work=$1
version=${2:-$(uv run --no-project --with packaging python ci/pypi-version.py)}
extras=${EXTRAS:-aws}
mkdir -p "$work"
[ -x "$work/venv/bin/python" ] || uv venv --quiet --python /usr/bin/python3 "$work/venv"
uv pip install --quiet --python "$work/venv/bin/python" --default-index https://pypi.org/simple \
  "etl-craft${extras:+[$extras]}==$version"
"$work/venv/bin/etl-craft" --version

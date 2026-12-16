#!/bin/sh
set -eu
# Run from repository root. mktemp avoids clobbering any existing environment.
root=$(mktemp -d ./.venv-smoke-XXXXXXXX)
trap 'rm -rf "$root"' EXIT
uv venv --python 3.13 "$root/env"
uv pip install --python "$root/env/bin/python" --no-deps ./packages/core
"$root/env/bin/python" -I tests/isolation.py

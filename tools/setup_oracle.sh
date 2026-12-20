#!/usr/bin/env bash
# Create an isolated venv with the real Metaflow package for differential tests.
set -euo pipefail
cd "$(dirname "$0")/.."
METAFLOW_VERSION="${METAFLOW_VERSION:-2.19.41}"
uv venv .venv-oracle --python 3.12
uv pip install --python .venv-oracle/bin/python "metaflow==${METAFLOW_VERSION}"
.venv-oracle/bin/python -c "import metaflow; print('oracle metaflow', metaflow.__version__)"

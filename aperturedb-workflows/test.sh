#!/usr/bin/env bash
# Exercise the workflow runtime with the SDK from this checkout.
set -euo pipefail
cd "$(dirname "$0")/.."
docker run --rm -e PIP_DISABLE_PIP_VERSION_CHECK=1 -v "$PWD:/src:ro" python:3.10-slim bash -euo pipefail -c '
    mkdir /build
    cp -r /src/VERSION /src/aperturedb /src/pyproject.toml /src/README.md /src/LICENSE /src/aperturedb-workflows /build/
    pip install --quiet --root-user-action=ignore /build /build/aperturedb-workflows pytest
    cd /tmp
    pytest -q /build/aperturedb-workflows/test
'

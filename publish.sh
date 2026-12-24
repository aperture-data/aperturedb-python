#!/usr/bin/env bash
# Build both versioned wheels from one clean copy of the release commit.
set -euo pipefail
cd "$(dirname "$0")"
revision=$(git rev-parse HEAD)
dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
mkdir "$dist/source"
git archive "$revision" | tar -x -C "$dist/source"
cd "$dist"
source source/version.sh
stamp_sdk_version source
python3 -m pip wheel --no-deps --wheel-dir . source/ source/aperturedb-workflows/

publish() {
    oras push "registry-1.docker.io/aperturedata/$1:$BUILD_VERSION" \
        --artifact-type application/vnd.aperturedata.python-wheel.v1 \
        --annotation "org.opencontainers.image.revision=$revision" \
        --annotation "org.opencontainers.image.version=$BUILD_VERSION" \
        "$2:application/zip"
}

sdk="aperturedb-$BUILD_VERSION-py3-none-any.whl"
workflows="aperturedb_workflows-$BUILD_VERSION-py3-none-any.whl"
# Check both versions before publishing either wheel.
[[ -f $sdk && -f $workflows ]]
publish aperturedb-python "$sdk"
publish aperturedb-workflows "$workflows"

#!/usr/bin/env bash
# Publish the SDK wheel as aperturedata/aperturedb-python:<version>. Publishing
# an existing version replaces its wheel with one built from this commit.
set -euo pipefail

cd "$(dirname "$0")"
source version.sh
read_version
target="registry-1.docker.io/aperturedata/aperturedb-python:$BUILD_VERSION"
wheel="aperturedb-${BUILD_VERSION}-py3-none-any.whl"
artifact_type=application/vnd.aperturedata.python-wheel.v1
revision=$(git rev-parse HEAD)

dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
# Build the committed sources in a clean tree so stale build/lib files on a
# reused runner cannot enter the release wheel.
mkdir "$dist/source"
git archive "$revision" | tar -x -C "$dist/source"
python3 -m pip wheel --no-deps --wheel-dir "$dist" "$dist/source"
cd "$dist"
oras push "$target" --artifact-type "$artifact_type" \
    --annotation "org.opencontainers.image.revision=$revision" \
    --annotation "org.opencontainers.image.version=$BUILD_VERSION" \
    "$wheel:application/zip"

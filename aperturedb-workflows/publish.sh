#!/usr/bin/env bash
# A runtime-only patch is a post-release of the matching SDK version.
set -euo pipefail

cd "$(dirname "$0")/.."
source version.sh
read_version
package_version=$(awk '$1=="__version__" && $2=="=" {print $3}' \
    aperturedb-workflows/aperturedb_workflows/__init__.py | tr -d '"')
if [[ $package_version != "$BUILD_VERSION" ]]; then
    suffix=${package_version#"$BUILD_VERSION".post}
    [[ $package_version == "$BUILD_VERSION.post$suffix" && $suffix =~ ^[1-9][0-9]*$ ]] ||
        { echo "Unexpected workflows version $package_version for SDK $BUILD_VERSION" >&2; exit 1; }
fi
BUILD_VERSION=$package_version
target="registry-1.docker.io/aperturedata/aperturedb-workflows:$BUILD_VERSION"
wheel="aperturedb_workflows-${BUILD_VERSION}-py3-none-any.whl"
artifact_type=application/vnd.aperturedata.python-wheel.v1
revision=$(git rev-parse HEAD)

dist=$(mktemp -d)
trap 'rm -rf "$dist"' EXIT
# Build the committed sources so stale files on a reused runner stay out.
mkdir "$dist/source"
git archive "$revision" aperturedb-workflows | tar -x -C "$dist/source"
python3 -m pip wheel --no-deps --wheel-dir "$dist" "$dist/source/aperturedb-workflows"
cd "$dist"
oras push "$target" --artifact-type "$artifact_type" \
    --annotation "org.opencontainers.image.revision=$revision" \
    --annotation "org.opencontainers.image.version=$BUILD_VERSION" \
    "$wheel:application/zip"

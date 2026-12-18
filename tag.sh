#!/bin/bash
set -euo pipefail

source "$(dirname "$0")/version.sh"

ref="refs/tags/$BUILD_VERSION"
commit=$(git rev-parse --verify 'HEAD^{commit}')
# A rebuild can move this release tag only if it still has the observed
# object ID. An empty lease requires the tag to be absent on first release.
expected=$(git ls-remote --refs origin "$ref" | awk -v ref="$ref" '$2 == ref {print $1}')
git push --no-follow-tags --force-with-lease="$ref:$expected" origin "$commit:$ref"

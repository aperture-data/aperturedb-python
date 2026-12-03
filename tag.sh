#!/bin/bash

set -e

BRANCH_NAME=$(git rev-parse --abbrev-ref HEAD)
if [ -z "$BRANCH_NAME" ]
then
    echo "This is on a merge branch. Will not continue"
    exit 0
fi

source $(dirname "$0")/version.sh

# Trigger read version
read_version
echo "Build version: $BUILD_VERSION"

git config --local user.name "github-actions[bot]"
git config --local user.email "41898282+github-actions[bot]@users.noreply.github.com"
# Release tags are the bare version, without a "v" prefix.
git tag -f "$BUILD_VERSION" "$(git rev-parse HEAD)"
git push origin "refs/tags/$BUILD_VERSION"

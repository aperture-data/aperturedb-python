#!/bin/bash
# Run with bash test/test_tag.sh. All pushes stay in a temporary repository.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR
export LC_ALL=C GIT_ALLOW_PROTOCOL=file GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
git init -q --bare "$work/origin.git"
git init -q -b main "$work/sdk"
cd "$work/sdk"
git remote add origin "$work/origin.git"
git config user.name "SDK test"
git config user.email "sdk-test@example.invalid"
git config push.followTags true
cp "$root"/{tag,version}.sh .
echo 1.0.3 > VERSION

# Both release consumers need a literal in their staged SDK source.
mkdir aperturedb
cp "$root/aperturedb/__init__.py" aperturedb/
source ./version.sh
stamp_sdk_version .
grep -Fxq '__version__ = "1.0.3"' aperturedb/__init__.py

git add .
git commit -qm first
git tag -a unrelated -m unrelated
ref=refs/tags/1.0.3
remote_tag() { git --git-dir="$work/origin.git" rev-parse "$ref"; }

bash tag.sh
first=$(git rev-parse HEAD)
[[ $(remote_tag) == "$first" ]]
git tag 1.0.3 "$first"
git commit -qm rebuild --allow-empty
bash tag.sh
bash tag.sh
[[ $(remote_tag) == "$(git rev-parse HEAD)" ]]
[[ $(git rev-parse "$ref") == "$first" ]]
[[ $(git --git-dir="$work/origin.git" tag --list) == 1.0.3 ]]

# A competing release moves the remote tag between lookup and push.
git commit -qm competing --allow-empty
git() {
    command git "$@"
    if [[ $1 == ls-remote ]]; then
        command git --git-dir=../origin.git update-ref refs/tags/1.0.3 refs/tags/1.0.3~1
    fi
}
export -f git
if bash tag.sh 2>"$work/push.log"; then
    echo 'Unexpectedly replaced the competing tag' >&2
    exit 1
fi
[[ $(remote_tag) == "$first" ]]
grep -q 'stale info' "$work/push.log"
unset -f git

echo 1.0.3.3 > VERSION
if bash tag.sh 2>"$work/push.log"; then
    echo 'Unexpectedly published a PyPI revision as an SDK tag' >&2
    exit 1
fi
grep -q 'Invalid SDK release version' "$work/push.log"
[[ $(git --git-dir="$work/origin.git" tag --list) == 1.0.3 ]]

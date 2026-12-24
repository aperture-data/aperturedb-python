# Shared by the release scripts, the wheel build and the docs image.
validate_version() {
    local part='(0|[1-9][0-9]{0,5})'
    if [[ ! $1 =~ ^$part\.$part\.$part$ ]]; then
        echo "Invalid SDK release version: $1" >&2
        return 1
    fi
}

BUILD_VERSION=$(cat "$(dirname "${BASH_SOURCE[0]}")/VERSION")
validate_version "$BUILD_VERSION" || return 1

# The PyPI publisher and docs reader require a literal in the staged SDK.
stamp_sdk_version() {
    local file=$1/aperturedb/__init__.py
    sed -i "s/^__version__ = .*/__version__ = \"$BUILD_VERSION\"/" "$file"
    grep -Fxq "__version__ = \"$BUILD_VERSION\"" "$file"
}

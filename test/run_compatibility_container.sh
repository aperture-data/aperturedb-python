#!/bin/bash
# Required modern SDK validation, using the test image already built by ci.sh.
#
#   run_compatibility_container.sh        start the stack, run the suite, stop the stack
#   run_compatibility_container.sh up     start the stack and record its database image
#   run_compatibility_container.sh test   run the suite against the stack that up started
#   run_compatibility_container.sh down   stop the stack
#
# ci.sh runs the steps separately so the stack starts while the test image builds.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"
cd "${SCRIPT_DIR}"
: "${RUNNER_NAME:?Set a unique runner name}"
usage="usage: run_compatibility_container.sh [up|test|down]"
action=${1:-all}
stack="${RUNNER_NAME}_sdk_compat"

qualification="$SCRIPT_DIR/../qualification"
selected_image="$qualification/sdk-selected-image"
mkdir -p "$qualification/sdk-compat" "$SCRIPT_DIR/output"

up() {
    rm -f "$selected_image"
    # Resolve the image supplied by this Compose artifact before starting any services.
    local selected
    selected=$(env -u APERTUREDB_IMAGE ./stack.sh image "$stack")
    if [[ ! "$selected" =~ ^(docker\.io/)?aperturedata/aperturedb(:[a-zA-Z0-9_.-]+)?@(sha256:[0-9a-f]{64})$ ]]; then
        echo "Compose must select an official ApertureDB image by digest." >&2
        exit 1
    fi
    local database_image="aperturedata/aperturedb@${BASH_REMATCH[3]}"
    printf '%s\n' "$database_image" > "$selected_image"

    PUBLISH_PORTS=false APERTUREDB_IMAGE="$database_image" LNZ_FORCE_SSL=true ./stack.sh up "$stack"
}

verify_stack() {
    if [[ ! -s "$selected_image" ]]; then
        echo "Start the stack first: run_compatibility_container.sh up" >&2
        exit 1
    fi
    python3 "${SCRIPT_DIR}/record_modern_stack.py" --project "$stack" \
        --output "$qualification/sdk-modern-stack.json"
    python3 "${SCRIPT_DIR}/require_modern_stack.py" "$qualification/sdk-modern-stack.json" --expected-image "$(cat "$selected_image")"
}

# Nothing has started until up has recorded the image.
down() {
    if [ -f "$selected_image" ]; then
        PUBLISH_PORTS=false APERTUREDB_IMAGE="$(cat "$selected_image")" LNZ_FORCE_SSL=true ./stack.sh down "$stack"
    fi
}

run_tests() {
    # Recheck the live service after the independent image build finishes.
    verify_stack
    # These exact host names are covered by the stack's generated CA certificate.
    # The Python runner rejects missing/plaintext/unverified/legacy endpoint configs.
    local endpoints='[{"host":"lenz","port":55551,"hello_version":2,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true},{"host":"http-proxy","port":8443,"rest":true,"hello_version":2,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true}]'
    docker run --rm --pull=never \
        --network="${stack}_default" \
        -v "$(pwd)/aperturedb/${stack}/ca:/ca:ro" \
        -v "$SCRIPT_DIR/output:/aperturedata/test/output" \
        -v "$qualification/sdk-compat:/compat-output" \
        -v "$(pwd)/pytest.ini:/aperturedata/test/pytest.ini:ro" \
        -e ADB_COMPAT_ENDPOINTS="$endpoints" \
        -e ADB_COMPAT_USERNAME=admin \
        -e ADB_COMPAT_PASSWORD=admin \
        -e ADB_COMPAT_JUNIT=/compat-output/junit.xml \
        -e PROJECT=aperturedata \
        -e KAGGLE_username=ci \
        -e KAGGLE_key=dummy \
        --workdir /aperturedata/test \
        --entrypoint python3 \
        "${SDK_TEST_IMAGE:-aperturedata/aperturedb-python-tests:latest}" run_compatibility.py
}

case "${action}" in
    up)
        trap 'down || true' EXIT
        up
        verify_stack
        trap - EXIT
        ;;
    test) run_tests ;;
    down) down ;;
    all)
        trap 'down || true' EXIT
        up
        run_tests
        ;;
    *)
        echo "${usage}" >&2
        exit 2
        ;;
esac

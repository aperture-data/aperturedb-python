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
selected_package="$qualification/sdk-selected-package"
selected_image="$qualification/sdk-selected-image"
mkdir -p "$qualification/sdk-compat" "$SCRIPT_DIR/output"

export PUBLISH_PORTS=false IMAGE_REPOSITORY_PREFIX=

up() {
    rm -f "$selected_package" "$selected_image"
    local package selected
    package=$(./stack.sh resolve "$stack")
    selected=$(ADB_COMPOSE="$package" ./stack.sh image "$stack")
    python3 verify_stack.py "$selected"
    printf '%s\n' "$selected" > "$selected_image"
    printf '%s\n' "$package" > "$selected_package"

    ADB_COMPOSE="$package" ./stack.sh up "$stack"
}

verify_stack() {
    if [[ ! -s "$selected_image" ]]; then
        echo "Start the stack first: run_compatibility_container.sh up" >&2
        exit 1
    fi
    python3 verify_stack.py "$(cat "$selected_image")" --project "$stack"
}

# The tag may have moved since startup. Tear down the same package we inspected.
down() {
    if [[ -s "$selected_package" ]]; then
        local package
        package=$(cat "$selected_package")
        ADB_COMPOSE="$package" ./stack.sh down "$stack"
    fi
}

run_tests() {
    # Recheck the live service after the independent image build finishes.
    verify_stack
    # These exact host names are covered by the stack's generated CA certificate.
    # The Python runner rejects missing/plaintext/unverified/legacy endpoint configs.
    local endpoints='[{"host":"proxy","port":55555,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true},{"host":"proxy","port":8443,"rest":true,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true}]'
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
    verify_stack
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

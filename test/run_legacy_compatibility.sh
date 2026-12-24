#!/bin/bash
# Exercise the SDK test image against a disposable ApertureDB 0.20.0 deployment.
set -euo pipefail
cd "$(dirname "$0")"
project="sdk_020_$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
package=$(ADB_COMPOSE=oci://aperturedata/aperturedb-compose-single-node:0.20.0 ./stack.sh resolve "$project")
echo "Testing $package"
work=$(mktemp -d)

# 0.20 publishes the native and HTTP listeners from two separate services.
cat > "$work/no-ports.yml" <<'YAML'
services:
  lenz:
    ports: !reset []
  http-proxy:
    ports: !reset []
YAML
compose() {
    DATA_DIR= IMAGE_REPOSITORY_PREFIX= docker compose -p "$project" -f "$package" -f "$work/no-ports.yml" "$@"
}
cleanup() {
    compose down --volumes
    rm -f "$work/ca.crt" "$work/no-ports.yml"
    rmdir "$work"
}
trap cleanup EXIT
image=$(compose config --images aperturedb)
[[ $image == aperturedata/aperturedb:0.20.0 ]]
compose pull --quiet
compose up --yes --detach --quiet-pull
running=$(docker inspect --format '{{.Image}}' "$(compose ps -q aperturedb)")
[[ $running == "$(docker image inspect --format '{{.Id}}' "$image")" ]]
echo "Testing $image ($running)"
compose cp lenz:/etc/lenz/certificate/tls.crt "$work/ca.crt"
chmod 644 "$work/ca.crt"

endpoints='[{"host":"lenz","port":55551,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true},{"host":"http-proxy","port":8443,"rest":true,"use_ssl":true,"ca_cert":"/ca/ca.crt","verify_hostname":true}]'
mkdir -p ../qualification/sdk-compat
docker run --rm --pull=never --network="${project}_default" \
    -v "$work/ca.crt:/ca/ca.crt:ro" \
    -v "$PWD/pytest.ini:/aperturedata/test/pytest.ini:ro" \
    -v "$PWD/../qualification/sdk-compat:/compat-output" \
    -e ADB_COMPAT_ENDPOINTS="$endpoints" -e PROJECT=aperturedata \
    -e KAGGLE_username=ci -e KAGGLE_key=dummy \
    --workdir /aperturedata/test --entrypoint python3 \
    "${SDK_TEST_IMAGE:-aperturedata/aperturedb-python-tests:latest}" \
    -m pytest -v --strict-markers --junitxml=/compat-output/legacy.xml \
    legacy_compatibility.py test_HelperCompatibility.py \
    test_LangChain.py::test_langchain_store_upsert_retriever_and_metadata \
    test_ServerVersionLoaders.py::TypedGenerators::test_live_csv_indexing_and_ingestion

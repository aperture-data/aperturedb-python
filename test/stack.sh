#!/bin/bash
# Start or stop an ApertureDB test stack from a published Compose artifact.
#
#   stack.sh up <project>     start the stack
#   stack.sh down <project>   stop it and delete its files
#
# ADB_COMPOSE selects the artifact; the default is dev, the newest athena main
# release. Each project keeps its files under aperturedb/<project>/:
#   ca/ca.crt    the stack's generated certificate, valid for
#                proxy and localhost; clients use it as their CA
#   data/        database and server logs (data/occipital_logs)
# Clients on the <project>_default network connect to proxy:55555 (native
# protocol) and https://proxy:8443/api/ (REST). Unless PUBLISH_PORTS is
# false, the stack also publishes TLS_PORT (55555), HTTP_PORT (80) and
# HTTPS_PORT (443) on GATEWAY (127.0.0.1).
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" &> /dev/null && pwd)"
ADB_COMPOSE=${ADB_COMPOSE:-oci://aperturedata/aperturedb-compose-single-node:dev}
CLEANUP_IMAGE=${CLEANUP_IMAGE:-alpine:3}

usage="usage: stack.sh up|down|resolve|image <project>"
action=${1:?$usage}
project=${2:?$usage}
# Compose project names; this also keeps the project inside aperturedb/.
case "${project}" in
    [a-z0-9]*) ;;
    *) echo "Project names start with a lowercase letter or digit." >&2; exit 2 ;;
esac
case "${project}" in
    *[!a-z0-9_-]*) echo "Project names use lowercase letters, digits, - and _." >&2; exit 2 ;;
esac
root="${SCRIPT_DIR}/aperturedb/${project}"

export DATA_DIR="${root}/data"
export GATEWAY=${GATEWAY:-127.0.0.1}

files=(-f "${ADB_COMPOSE}")
if [ "${PUBLISH_PORTS:-true}" == "false" ]; then
    files+=(-f "${SCRIPT_DIR}/no-ports.yml")
fi

compose() {
    docker compose -p "${project}" "${files[@]}" "$@"
}

# The gateway can reach the private Lenz and database listeners.
wait_for_stack() {
    compose exec -T proxy python3 - <<'PY'
import socket
import time
from urllib.request import urlopen

deadline = time.monotonic() + 60
while True:
    try:
        for url in ("http://127.0.0.1:8082/ready", "http://lenz:58085/ready"):
            with urlopen(url, timeout=2):
                pass
        # Lenz reports listener readiness before the database finishes startup.
        with socket.create_connection(("occipital", 55555), timeout=2):
            pass
        break
    except OSError as error:
        if time.monotonic() >= deadline:
            raise SystemExit(f"Stack readiness check failed: {error}")
        time.sleep(1)
PY
}

# The server writes its files as root; delete them from a container.
remove_files() {
    if [ -e "${root}" ]; then
        docker run --rm -v "${SCRIPT_DIR}/aperturedb:/stacks" --entrypoint rm \
            "${CLEANUP_IMAGE}" -rf "/stacks/${project}"
    fi
}

case "${action}" in
    resolve)
        [[ $ADB_COMPOSE == oci://* ]] || { echo "Expected an OCI Compose package" >&2; exit 1; }
        artifact=${ADB_COMPOSE#oci://}
        # ORAS requires an explicit registry for Docker Hub repositories.
        if [[ $artifact == aperturedata/* ]]; then
            artifact=registry-1.docker.io/$artifact
        fi
        reference=$(oras resolve --full-reference "$artifact")
        [[ $reference =~ ^[^[:space:]]+@sha256:[0-9a-f]{64}$ ]] || {
            echo "Expected a Compose package digest" >&2; exit 1; }
        printf 'oci://%s\n' "$reference"
        ;;
    image)
        compose config --images occipital
        ;;
    up)
        compose down --volumes --remove-orphans > /dev/null 2>&1 || true
        remove_files
        mkdir -p "${root}/ca" "${DATA_DIR}/occipital_db" "${DATA_DIR}/occipital_logs"
        compose pull --quiet
        # A remote artifact asks to confirm its variables; CI has no terminal.
        compose up --detach --yes --quiet-pull
        wait_for_stack
        compose cp "proxy:/etc/aperturedb/certificate/${TLS_CERT_FILENAME:-tls.crt}" "${root}/ca/ca.crt" > /dev/null
        chmod 644 "${root}/ca/ca.crt"
        ;;
    down)
        compose down --volumes --remove-orphans
        remove_files
        ;;
    *)
        echo "${usage}" >&2
        exit 2
        ;;
esac

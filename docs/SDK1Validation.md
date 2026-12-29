# Python SDK release validation

Run both suites from the repository root with the same SDK test image built
from the current checkout. Set `SDK_TEST_IMAGE` if the local image has a tag
other than `aperturedata/aperturedb-python-tests:latest`.

```bash
ADB_COMPOSE=oci://aperturedata/aperturedb-compose-single-node:1.0.0 \
  RUNNER_NAME=sdk_validation ./test/run_compatibility_container.sh
./test/run_legacy_compatibility.sh
```

Each runner resolves its single-node Compose package by digest with ORAS 1.3,
starts an isolated stack and tears it down after testing. Both suites use
native TLS and HTTPS with certificate and hostname verification. They exercise
authentication, binary uploads, streaming, reconnection, descriptor search,
graph queries, image similarity, LangChain and CSV ingestion with indexing.

## ApertureDB 1.0.0

Before and after testing, the runner verifies that the running `occipital`
container uses the package's exact `aperturedata/occipital` build tag and
the local image ID for that tag. The version and full commit in the container's
environment must match the tag. Omitting `ADB_COMPOSE` selects the `dev` package.

The full suite also checks connection pooling, session handling, attributed
query failures, process-worker reauthentication, model-backed helpers and CLI
timing. The runner writes the selected image to `qualification/sdk-selected-image`,
the JUnit report to `qualification/sdk-compat/junit.xml` and HTML coverage to
`test/output/index.html`.

## ApertureDB 0.20.0

The runner checks the package's `aperturedata/aperturedb:0.20.0` image against
the running database and verifies the server version with `GetStatus`.
The focused suite checks protocol discovery, session renewal across clones,
request errors, batch failures without command positions and dataset paging.
The JUnit report is written to `qualification/sdk-compat/legacy.xml`.

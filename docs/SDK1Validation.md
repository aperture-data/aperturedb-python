# Python SDK release validation

Run the integration suite from the repository root with an SDK test image built
from the current checkout. Set `SDK_TEST_IMAGE` if the local image has a tag
other than `aperturedata/aperturedb-python-tests:latest`.

```bash
RUNNER_NAME=sdk_validation ./test/run_compatibility_container.sh
```

The runner resolves the single-node Compose package by digest with ORAS 1.3,
starts an isolated stack and tears it down after testing. The suite uses
native TLS and HTTPS with certificate and hostname verification. It exercises
authentication, binary uploads, streaming, reconnection, descriptor search,
graph queries, image similarity, LangChain and CSV ingestion with indexing.

Before and after testing, the runner verifies that the running `occipital`
container uses the package's exact `aperturedata/occipital` build tag and
the local image ID for that tag. Compose supplies the release metadata at
runtime. The version and full commit must match the tag. Omitting
`ADB_COMPOSE` selects the `dev` package.

The suite also checks connection pooling, session handling, attributed
query failures, process-worker reauthentication, model-backed helpers and CLI
timing. The runner writes the selected image to `qualification/sdk-selected-image`,
the JUnit report to `qualification/sdk-compat/junit.xml` and HTML coverage to
`test/output/index.html`.

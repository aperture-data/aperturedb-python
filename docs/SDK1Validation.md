# Python SDK release validation

The integration tests use a single-node Compose package. The runner uses
ORAS 1.3 to resolve the package once for startup and teardown. It checks
the running `occipital` service against the package's `aperturedata/occipital` build tag
before and after testing. The server version and full commit must match the tag.
SDK releases require a server built from `main`.

A single stack serves native TLS and HTTPS with certificate and hostname
verification. Both transports exercise authentication, binary uploads,
streaming, reconnection, descriptors, graph queries and image similarity.
The same run also checks native connection pooling, SDK session handling,
CSV ingestion and indexing, process-worker reauthentication, model-backed
helpers and CLI timing for both connection profiles.

Run the integration suite from the repository root with a test image built from
the current checkout.

```bash
RUNNER_NAME=sdk_validation ./test/run_compatibility_container.sh
```

Local runs default to `oci://aperturedata/aperturedb-compose-single-node:dev`.
Set `ADB_COMPOSE` to select another published artifact. The runner writes the
selected image to `qualification/sdk-selected-image`, the JUnit report to
`qualification/sdk-compat/junit.xml` and HTML coverage to `test/output/index.html`.

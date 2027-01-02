# ApertureDB Python SDK

[![PyPI version](https://badge.fury.io/py/aperturedb.svg)](https://badge.fury.io/py/aperturedb)
[![Python versions](https://img.shields.io/pypi/pyversions/aperturedb.svg)](https://pypi.org/project/aperturedb/)
[![License](https://img.shields.io/pypi/l/aperturedb.svg)](https://github.com/aperture-data/aperturedb-python/blob/main/LICENSE)
[![Build Status](https://github.com/aperture-data/aperturedb-python/actions/workflows/main.yml/badge.svg)](https://github.com/aperture-data/aperturedb-python/actions)

The **ApertureDB Python SDK** provides a seamless interface for interacting with [ApertureDB](https://docs.aperturedata.io/Introduction/WhatIsAperture), the purpose-built database for storing, managing, and querying visual data (images, videos) alongside metadata, embeddings, and annotations.

This SDK includes comprehensive utilities to efficiently ingest and retrieve data, manage graph-based metadata, perform similarity searches on embeddings, and seamlessly integrate with the broader ML/AI ecosystem.

## Connecting and querying

The Python SDK requires ApertureDB query protocol version 4.
The default `Connector` uses native TCP with TLS. For HTTPS use `ConnectorRest`
or a profile with `use_rest=True`. Connect to the public proxy in either case.

`results, blobs = client.query(commands, blobs)` returns the command array and
output files. Read `results.header` for the query status, outcome and any error
code. With `query_stream()`, use `result.header` and `result.json` before
consuming `result.blobs`. A file the server cannot prepare appears in its
original slot as a dict with `status` −1 and an `info` message. If delivery
fails after it starts, `query()` returns a dict with `successful_bytes` and
`size` for that file. When [streaming](docs/SDK1Migration.md#stream-large-responses),
catch `IncompleteBlobError` for that file and continue to the next one.
If a write returns `write_unconfirmed` or the connection drops, check what
was saved before retrying.

For a failed input on v4, use `UploadError(info)` or
`PartialUpload(data, size)` from `aperturedb.types` in its original blob slot.
Both query methods accept these values. See [failed and partial uploads](docs/SDK1Migration.md#failed-and-partial-uploads)
for conditional adds and selecting frames from a partial video.

[Query error handling](docs/SDK1Migration.md#locate-a-failed-command) explains
how to interpret an error code, locate a failed command by zero-based
index, and opt in to retrying independent inputs after a confirmed rejection.

SDK helpers and loaders generate ApertureDB 1.0 commands, and custom query
generators must do the same. Supply application class names on inserts and use
native vector indexes. `AddConnection` takes a connection name and source and
destination references. Grouped connection selectors put class names under
`class` and endpoint types under `target`.
[Connection, query and streaming examples](docs/SDK1Migration.md)

## 🚀 Integrations & Capabilities

The SDK is designed for modern ML workflows and offers seamless integrations with (some require additional dependencies):
*   **Deep Learning Frameworks:** Seamless conversion of ApertureDB queries into `PyTorch` (`PyTorchDataset.ApertureDBDataset`) and `TensorFlow` (`ApertureDBTensorFlowDataset`) data loaders for immediate model training.
*   **Vector Search & Embeddings:** First-class support for storing and retrieving high-dimensional descriptors, including native embedding extraction utilizing `CLIP` (requires `openai-clip`) and `Facenet`.
*   **Distributed Data Processing:** Integration with `Dask` to handle parallelized data loading and large-scale query execution.
*   **Cloud Storage Integrations:** Easy handling of assets stored remotely using `Boto3` (AWS S3) and Google Cloud Storage.
*   **ML Croissant:** Native parsing and handling of datasets aligned with the ML Croissant metadata format (requires `mlcroissant`).
*   **Knowledge Graphs:** Ability to execute and map SPARQL queries natively into the database (requires `rdflib`).

## 📦 Installation

To install the SDK in a standard virtual environment with all core integrations (such as PyTorch and TensorFlow support):

```bash
pip install "aperturedb[complete]"
```

To install just the base client without optional deep learning extras:

```bash
pip install aperturedb
```

For a release, change only the root `VERSION` file. The SDK and workflows
wheels, Git tag, and docs use its three-part version. Infra adds a fourth
number on PyPI when the package contents change under an existing version.

CI builds can install the promoted wheel from Docker Hub with ORAS. SDK main
publishes the versioned artifact first (for example, `1.0.3`). That tag is
available as soon as the SDK release completes. Infra assigns `latest` to the
wheel and publishes it to PyPI when the component reaches main.

Use a Python base image and install the versioned wheel with ORAS and pip.

```bash
wheel_dir=$(mktemp -d)
oras pull registry-1.docker.io/aperturedata/aperturedb-python:1.0.3 -o "$wheel_dir"
python -m pip install "$wheel_dir"/aperturedb-*-py3-none-any.whl
```

## Query timeouts

Queries have no time limit by default. Set `query_timeout` in seconds on the connector or
`Configuration` to limit every query. Pass `timeout` to `query` or `query_stream` to
override that limit for one request.

```python
db = Connector(host="db.example.com", user="admin", password=password, query_timeout=60)
db.query(long_query, timeout=600)
db.query(longer_query, timeout=0)  # no limit
```

The limit includes connecting, logging in, sending the query and reading the response.
For streams, time between reads counts too. DNS lookups and blocking HTTP operations
can delay detection of a timeout.

When the SDK detects a timeout, it closes the connection and raises
`QueryTimeoutError` from `aperturedb.QueryError`. The server may already have
saved changes by the time it detects the disconnect, so the SDK does not replay
the query. The next query reconnects automatically.

## Authentication and shared sessions

The SDK signs in when you first run a query and renews the session as needed.
If the server rejects a session before running a query, the SDK renews it and
retries that query once. If credentials are rejected, the query raises an
exception.

The SDK exchanges a password or assigned personal token (`adbp_`) for a signed
token. Set `token_lifetime` (seconds) on the connector or `Configuration` to choose how
long each token stays valid; without it, tokens never expire. The SDK
signs in again shortly before the token expires, and when the server reports
`token_expired`. A configured signed token (`adbs_`) is sent with every query as is.
When it expires, queries raise `QueryError` with code `token_expired`. Create
a new signed token to continue.

Use a separate `Connector` for each thread, created with `db.clone()`. Clones
share a session, so concurrent requests reuse the same login and coordinate
session renewal. Dask tasks create independent sessions using the same configured
credentials, allowing each process to renew its own session.

On servers that apply security changes immediately, existing connectors observe
updated permissions on subsequent queries. Removing a user's access or revoking
their configured credentials can cause those queries to fail. Queries sent to
replicas may briefly observe earlier permissions while replication catches up.
Permission errors are returned to the caller. Explicit `Authenticate` queries
also return their errors without automatic session recovery.

## 📚 Documentation & Examples

*   [Getting Started Guide](https://docs.aperturedata.io/Setup/QuickStart)
*   [Python SDK Reference](https://docs.aperturedata.io/python_sdk)
*   [Simple Examples and Concepts](https://docs.aperturedata.io/guides/basics)
*   [Advanced ML Usage Examples](https://docs.aperturedata.io/guides/advanced)
*   [Sample Applications](https://docs.aperturedata.io/guides/applications)

## 🛠 Development Setup

The recommended way to contribute is to clone this repository and perform an editable installation:

```bash
git clone https://github.com/aperture-data/aperturedb-python.git
cd aperturedb-python
pip install -e '.[dev]'
```

## 🧪 Running Tests

The tests in `test/` run against an ApertureDB stack (`occipital`, `lenz`,
`proxy` and `webui`). Set `ADB_COMPOSE` to select a published single-node Docker
Compose package. The default is
`oci://aperturedata/aperturedb-compose-single-node:dev`.

If you'd like to bring up the environment manually, ensure your working directory is `test/` and run:

```bash
./stack.sh up local
```

The proxy publishes native TLS on `localhost:55555` and HTTPS on `localhost:443`. Set `TLS_PORT` and `HTTPS_PORT` to use other ports. `./stack.sh down local` stops it and deletes its files.

### Development Environment Adjustments

To connect to the local test environment natively from your host, edit `test/dbinfo.py` to match the published ports and the stack's CA:
```python
DB_TCP_HOST = 'localhost'
DB_REST_HOST = 'localhost'
DB_TCP_PORT  = 55555  # TLS_PORT
DB_REST_PORT = 443    # HTTPS_PORT
CA_CERT      = 'aperturedb/local/ca/ca.crt'
```

### Executing Tests

Run the release integration suite from the repository root with ORAS 1.3
installed and a test image built from the current checkout.

```bash
RUNNER_NAME=sdk_local ./test/run_compatibility_container.sh
```

The suite exercises native TLS and HTTPS on one server. Build instructions are
in the [testing guide](robots.md).

To run a specific test file against the local stack, use the test directory.

```bash
cd test
PROJECT=aperturedata KAGGLE_username=ci KAGGLE_key=dummy coverage run -m pytest test_Session.py -v -s --log-cli-level=DEBUG
```

*(Note: The test suite assumes a Linux x86_64 environment. Adjustments may be required for macOS or Windows.)*

## ⚙️ Runtime Configuration Variables

The following environment variables can modify the runtime behavior of the SDK, which is particularly useful for debugging:

| Variable | Type | Description | Default Value |
| --- | --- | --- | --- |
| `ADB_DEBUGGABLE` | `flag` | If set (to any value), allows the application to register a fault handler that dumps a trace when `SIGUSR1` is sent to the process. | *Not set* |
| `LOG_FILE_LEVEL` | `string` | The threshold for emitting log messages into the `error<timestamp>.log` file. | `WARN` |
| `LOG_CONSOLE_LEVEL`| `string` | The threshold for emitting log messages to `stdout`. | `ERROR` |
| `ADB_LOG_FILE` | `string` | Custom file path for the log output. | *Not set* |

## 🐞 Bug Reports & Contributing

*   **Bugs:** Please report any issues regarding functionality, documentation, or tests by creating a [GitHub Issue](https://github.com/aperture-data/aperturedb-python/issues).
*   **Contributing:** We welcome Pull Requests! When submitting a PR, include a brief description of the problem and the implemented fix.
*   **Coding Standards:** Our CI enforces coding style guidelines using `autopep8` and trailing whitespace checks. If a PR encounters failures, review the CI logs for details on the offending lines.

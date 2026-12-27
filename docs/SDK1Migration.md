---
slug: /python_sdk/compatibility/1.0.0
sidebar_label: Connections and queries
sidebar_position: 1
---

# Connections, queries and streaming

Python SDK 1.0.2 supports ApertureDB 0.20.0 and servers using query protocol v4. Install with
`pip install -U "aperturedb==1.0.2.*"`. The SDK detects the server before
authentication. Check `client.protocol_version` for the selected protocol.

| Server | Native transport | HTTP response | Session renewal |
| --- | --- | --- | --- |
| 0.20.0 | Hello v1 and protobuf | JSON with base64 blobs | Refresh token |
| Protocol v4 | Direct TLS and protocol v4 | JSON array followed by binary records | Sign in again |


Use `Connector` for native TCP with TLS or `ConnectorRest` for HTTPS.
A profile can select HTTPS with `use_rest=True`. Connect to the public
proxy on the configured port. Native TLS starts when the connection opens.
If your deployment enables plaintext TCP, explicitly select its separate
port and `use_ssl=False`.

## Buffered queries

`client.query(commands, blobs)` returns `(json_response, output_blobs)` after
reading the complete response. The SDK can retry connection establishment. It
can also renew a session and retry a query if authentication failed before any
commands ran. If the connection fails after transmission, inspect committed
effects before retrying a write. The SDK leaves that retry to the caller.
Dataset wrappers follow the same rule and create independent sessions in forked
workers before sending queries.

On 0.20.0, `query_stream()` exposes the buffered response through the same
iterator. The SDK supplies a version 1 result header with outcome `applied`
for successful reads and writes. A transaction failure
can lack a command position and a commit outcome. In that case the SDK
returns an empty result array, sets `outcome` to `unknown`, and preserves
the server's message in `header["info"]`. Check what was saved before retrying.
Only an explicit session rejection allows automatic renewal and retry.
The `token_lifetime` option and signed tokens require server 1.0.0.

### Protocol v4 file results

Each entry in `output_blobs` is a `bytes` object, including `b""` for an
empty file, or an error dict such as
`{"status": -1, "info": "Could not prepare blob."}`. An error occupies
one position. Later files retain their original indices. Check each entry
even when `last_query_ok()` is true because that method checks the query
and command statuses.

If the server starts sending a file and then cannot read the rest, it pads
the remaining bytes with zeros. The SDK checks the successful byte count at
the end of the file and returns a dict such as
`{"status": -1, "info": "Incomplete blob", "successful_bytes": 48, "size": 100}`.
The padded bytes are discarded.

Protocol v4 uses the same blob records for requests and responses over
native TCP and HTTP. Each record starts with a signed 64-bit byte length,
followed by the payload and an unsigned 64-bit count of successful bytes.
Both integers use big-endian byte order. For a complete upload, both
numbers equal the payload size. An empty file still takes
16 bytes on the wire, with both fields set to zero.

A negative length gives the size of a UTF-8 JSON error object, up to 4,096
bytes. It must contain exactly `status` set to `-1` and a nonempty `info`
string. The trailer must equal the JSON byte length, the absolute value of
the signed length. A zero or mismatched trailer invalidates the message.

If a sender encounters an error after announcing a positive length, it must
fill the rest of the declared payload and report the valid prefix length in
the trailer. Receivers ignore bytes after that prefix.

HTTP queries and replies use `application/json`. Read
`ApertureDB-Array-Size` bytes of UTF-8 JSON followed by exactly
`ApertureDB-Blob-Count` binary records. Both headers are required even
with zero blobs. Only a zero-blob body can be parsed in full as JSON.
Clients must send `Content-Length` for the entire POST body, including
both 8-byte fields for every blob.
Responses can stream without a total length. Check HTTP completion after
the last record before treating the response as complete.

Both native and HTTP connections read the declared number of UTF-8 bytes
for the result array, including surrounding whitespace. The SDK preserves
integers, including signed and unsigned 64-bit
values, as Python `int` objects. It returns numbers written with a decimal
point or exponent as Python `float` objects regardless of the process locale.
If a float overflows, the SDK raises `ProtocolError` (a subclass of `ConnectionError`),
discards the entire response and reconnects on the next query. It does not
replay the failed query. A write may already have committed.

## Failed and partial uploads

On v4, `query()` and `query_stream()` accept the following inputs in the
same ordered list. Keep every command's input in its original position.

- Pass bytes for a complete file, including `b""` for an empty file.
- Pass `UploadError(info)` when the source failed before providing data.
  The message must be a nonempty string. Its JSON error object must fit
  in 4,096 UTF-8 bytes, including escaping and field names.
- Pass `PartialUpload(data, size)` when you have only a prefix. Supply
  just the valid bytes in `data` and the original total byte count in
  `size`. A prefix can be empty. Its length must be less than `size`,
  which must be a positive signed 64-bit integer. The SDK sends the
  remaining zeros in bounded chunks. The full declared size counts
  toward the message limit and HTTP `Content-Length`.

Use these types from `aperturedb.types`. The SDK rejects dictionaries
as uploads, including error objects from an earlier response.

On ApertureDB 0.20.0, either type raises `ValueError` before the SDK sends
the command array.

For a correctly framed upload error or incomplete upload, a command that
needs unavailable data gets `status` set to `-1`, an `info` message and the
zero-based `blob_index`. The same applies to commands that need its result.
Independent commands still run. Check the query header and every command
result before retrying any writes.

- If a required input is unavailable and no write succeeds, the query
  returns status `422`, outcome `blocked` and code `input_unavailable`.
  This includes read-only queries such as a `FindDescriptor` missing
  its search vector. Successful reads keep their results and output blobs.
- If any write ran successfully, the query can return `200` with outcome
  `completed` even when other commands could not use their inputs.

An add with `if_not_found` can reuse an existing match without the upload.
For a partial video, `AddVideo` can use the valid prefix when an explicit
`frames` or `interval` operation selects only frames the server can decode
and verify from that prefix.

For example, a source may be unavailable for a file already stored.
A matching `if_not_found` condition returns status 2. Without a match,
the second command returns status −1 because it needs the missing file.

```python
from aperturedb.types import UploadError

commands = [
    {"AddBlob": {"class": "Reports", "properties": {"key": "daily"}}},
    {"AddBlob": {"class": "Reports", "if_not_found": ["$key", "==", "daily"]}},
]
results, _ = client.query(commands, [b"report", UploadError("Source unavailable")])
print(results.header, results[1]["AddBlob"])
```

If a video read stops early, request only the frames you need. Here
`prefix` contains the available bytes and `file_size` is the intended total.
The selection needs frames 1, 3 and 5. Inspect the command result to see
whether the server could verify all three.

```python
from aperturedb.Operations import Operations
from aperturedb.types import PartialUpload

selection = Operations().interval(1, 7, 2).get_operations_arr()
commands = [{"AddVideo": {"class": "Samples", "operations": selection}}]
with client.query_stream(commands, [PartialUpload(prefix, file_size)]) as reply:
    print(reply.header, reply.json)
```

## Locate a failed command

The returned `QueryResults` is a list with a `header` attribute. Read
`results.header` for this submission or `client.response_header` for the
most recent response. The 1.0.0 query header contains `version`, `status` and
`outcome`. Errors add `code`. If `code` is `blob_count_mismatch`, compare
`expected_blobs` and `received_blobs`.

On protocol v4, a successful query always returns status `200` and outcome
`completed`. This applies to reads, writes, mixed batches and authentication.
Check each command and output blob as well. A 4xx or 5xx explains why
the query or its delivery failed. Use `outcome` to decide whether a write
can be retried.

| Outcome | Meaning and next action |
| --- | --- |
| `completed` | The query finished. Check each command before repeating a write. |
| `rejected` | The server refused the query before execution. Correct the request or restore access before retrying. |
| `blocked` | A required input was unavailable and no write succeeded. Check each affected upload. |
| `failed` | A read failed during execution. Check available command results and output blobs. |
| `rolled_back` | Changes were undone. Earlier results and output blobs remain useful for diagnosis. |
| `stalled` | The query executed and any writes committed. The server could not prepare the result. Retrieve results separately. Never repeat the write. |
| `unknown` | The server could not confirm whether changes were saved. Check the affected records before resubmitting. |

A complete v4 response with status `502`, outcome `unknown` and code
`backend_response_lost` means the gateway lost the database response.
The SDK returns that result and keeps the connection available for the
next query. It does not replay the write.

When the server identifies a command, the result array matches the original
order. Every slot names its command. A `null` value means no result is
available for that slot. Query errors without command results return `[]`.
The SDK derives `QueryError.command_index` from the **zero-based** position.
A lost connection may leave you without a response at all. Treat that write
as uncertain.

For example, if the second command requires a unique match and finds none,
the header can be

```json
{"version":4,"status":409,"outcome":"rolled_back","code":"unexpected_count"}
```

The array preserves the first command's result. Its insert was undone.

```json
[
  {"AddEntity":{"status":0}},
  {"FindEntity":{"status":3,"info":"Expected 1 match but found 0."}},
  {"AddBlob":null}
]
```

Command status 0 indicates success, 1 an empty or skipped result and 2 an
existing object. Failures include −1 for a command error, 3 for an unexpected
match count, 4 for an oversized result and 5 for a schema error. Read
`info` for details. `last_query_ok()` checks both query and command status.
Helpers can require a narrower
set of accepted statuses. Rejecting a normal result in the SDK does not
undo database changes. `Utils.execute()` and
`execute_query(..., raise_on_error=True)` raise `QueryError`.

```python
from aperturedb.QueryError import QueryError
from aperturedb.Utils import Utils

try:
    response, output = Utils(client).execute(commands, blobs)
except QueryError as error:
    print(error.query_status, error.outcome, error.code)
    print(error.status, error.info)
    if error.command_index is not None:
        print(error.command_index, error.command)
```

### Parallel loading

Use `aperturedb.CommonLibrary.execute_query(client, commands, blobs)` to
submit a single batch. For manual preparation,
`ParallelQuery.generate_batch` takes a `QueryBatch` of `QueryInput` objects.

For each input with results, define
`response_handler(self, commands, inputs, responses, outputs, input_index)`.
For `ParallelQuerySet`, add `set_index` immediately after `self`.
The indices refer to the original input and stage, even if other inputs were
skipped. Slicing an SDK generator retains its source positions. For example,
`generator[2:8:2][::-1]` reports input indices 6, 4 and 2, including through
transformers. A plain Python list supplied to the loader starts at 0.

A generator can define `error_handler(self, error)`. Each request error,
unexpected command status or failed output blob produces one `QueryError`. A request error
without a reliable command position has no input position. Its `query` and
`blobs` contain the submitted batch. When the position is known, they contain
the original failed item. Avoid logging payloads that contain sensitive data.

For example, if inputs 0, 1 and 2 contain one, two and one commands,
`command_index=2` identifies the second command of input 1. The handler
receives `input_index=1` and `input_command_index=1`. For conditional query
sets, `set_index` identifies the transaction in the sequence. These positions
are independent of graph reference IDs such as `_ref`.

Each response callback receives only the output blobs for its input.
Its `responses.header` describes the entire query.
Use `blobs_start`, `_blob_index` and `_blobs_start` directly with that
callback's blob list. The raw response retains positions in the full
request's output. A failure's `command_index` always refers to the submitted
command array.

For a failed upload, `error.response["blob_index"]` identifies the input
blob in the submitted batch. The loader never retries `input_unavailable`,
even with `retry_failed_batches=True`. Use `client.query()` or
`execute_query()` to inspect independent read results after a query error.

For a failed output blob, `error.blob_index` gives its zero-based index in
the full response. The response handler receives the error dict alongside
the other files for that input. `execute_query()` returns code 2 for blob
errors and retains all output slots. With `raise_on_error=True` it raises
`QueryError` after reading the response. Blob failures never trigger a retry.

If the SDK cannot prepare an input, the error identifies the input and,
when available, its local command. No request was sent, so the server
status and request command index are absent. Supply each input's blobs in
its own command order. The SDK checks each input's blob count before
combining them so a missing file cannot shift another input's files.
On transport failure or a malformed response, the handler receives the
whole batch. Check what was saved before sending any writes again.

By default a failed transaction ends that batch. When each generator item
is independent and partial ingestion is acceptable, use

```python
loader.ingest(generator, batchsize=100, retry_failed_batches=True)
```

`ParallelQuery.query()` supports the same option. The loader can retry
queries with outcome `rejected`, `failed` or `rolled_back`. If the server
identifies exactly one invalid command, unexpected match count or schema
error, the loader removes the whole affected input. It submits the
remaining independent inputs together. Each further retry must identify
another failed input.
Invalid inputs identified before submission can also be omitted.
Original indices survive omissions. The loader never retries outcomes
`completed`, `blocked`, `stalled` or `unknown`, transport failures or oversized
responses. Dask and `ParallelQuerySet` reject the option.

`get_times()` records each attempt. `error_counter` counts failed attempts
and worker errors. Use `get_succeeded_queries()` to count successful inputs
and `get_succeeded_commands()` to count accepted commands. The loader
cannot count individual successes if the server returns no command
results. With `stalled`, any writes still committed. Never repeat them.

## Stream large responses

The following example uses incremental delivery on 1.0.0.

```python
from shutil import copyfileobj
from tempfile import TemporaryFile
from aperturedb.CommonLibrary import create_connector
from aperturedb.QueryError import IncompleteBlobError

client = create_connector()
query = [{"FindImage": {"with_class": "Photos", "blobs": True}}]
with client.query_stream(query) as result:
    print(result.header, result.json)
    for index, blob in enumerate(result.blobs):
        if isinstance(blob, dict):
            print(index, blob["info"])
            continue
        with TemporaryFile() as pending:
            try:
                for chunk in blob.iter_chunks():
                    pending.write(chunk)
            except IncompleteBlobError as error:
                print(index, error.successful_bytes, error.size)
                continue
            pending.seek(0)
            with open(f"image-{index}.bin", "wb") as output:
                copyfileobj(pending, output)
```

JSON metadata is available immediately. `blob.read()` collects one blob,
while `blob.iter_chunks()` bounds application buffering. Treat every chunk
as provisional until the final read checks the byte count. Before that check
`blob.successful_bytes` is `None`. Afterward it equals `blob.size` on success.
For a smaller count, the final read raises `IncompleteBlobError`. Discard any
chunks for this file. Both `blob.error` and `error.response` contain the same
dict that `query()` would return. Continue with the next slot.

An error dict is already consumed. Finish each binary blob before requesting
another. The SDK verifies HTTP completion after the last blob or immediately
after a JSON-only response. A missing trailer, malformed response or
interrupted transfer raises `ConnectionError` and closes the connection.
Exiting the context with unread data also closes the connection. Use a cloned
connector to run another query while a stream is active.

## Classes, descriptors and helpers

Raw queries use the connected server's command language. The SDK does
not translate user commands. On 0.20.0, use descriptor sets and pass
`set` when searching for descriptors. Do not add a media class to `AddImage`,
`AddVideo` or `AddBlob`. SDK wrappers and loaders select command forms
from the connector. Offline builders default to 1.0.0.

The following examples use ApertureDB 1.0.0. Specify the application class
on additions, use array-expression constraints, and put `limit` and `sort` at
the command level.
Owner selectors use `image_ref`/`video_ref` when finding regions or video parts,
and `bounding_box_ref`/`polygon_ref`/`frame_ref`/`clip_ref` for their parents.
To create a customer connection, supply its name as a string, for
example `{"AddConnection":{"class":"HasLine","src":1,"dst":2}}`. The referenced
objects determine the endpoint classes and types. Inline `connect` also takes a
string connection name and a reference, for example `{"ref":2,"class":"HasLine"}`.
Use `is_connected_to` to traverse customer connections and the loader's batch
size to group insertions.

For a raw batch search, check that the server's `GetApiSchema` lists
`n_descriptors` on `FindDescriptor`. Use `FindDescriptor` as both the request
and response key. Set `engine`, `k_neighbors` and `n_descriptors`, then send
that many equal-length float32 vectors in one blob. Each input selects up to
`k_neighbors` matches. A descriptor selected for several inputs counts once.
With `distances: true`, one input returns `_distance` and multiple inputs
return `_distances` with one `[input_index, score]` pair per input. Use the
zero-based index to match each score to its vector. Pairs are sorted by score.
The count defaults to one with `k_neighbors`. For a metadata search, omit
`k_neighbors` and the input blob, and omit `n_descriptors` or set it to zero.

The SDK helpers generate these command forms.

```python
from aperturedb.Utils import Utils
from aperturedb.Descriptors import Descriptors

utils = Utils(client)
assert utils.create_vector_index(
    "Embeddings", 768, metric="CS", kind="hnsw",
    metadata={"model": "example-model"})

neighbors = Descriptors(client)
neighbors.find_similar("Embeddings", vector, 10, metric="CS")
```

On ApertureDB 1.0, pass `max_exact_scan=16384` to `find_similar` to cap an
automatic exact scan at 16,384 matching indexed descriptors per index and
metric. ACORN supports this limit directly. For HNSW, also pass
`filtered_knn=True`. Omitting the cap or passing zero leaves the automatic
scan uncapped. Raw `FindDescriptor` queries take these options at the command
level.

The helpers use a descriptor class and its native vector indexes. The
`add_descriptorset`, listing, counting and removal helpers keep their names and
work on descriptor classes. Pass index properties in `metadata` and select the
class with `FindDescriptor.with_class`. When multiple index configurations
exist, pass the engine and metric to select one. Native index results include
metadata, stats and endpoint selectors.

`Utils.get_schema()` returns the server's schema, with `nodes` and `edges`
arrays. Type-qualified selectors such as `image:Photos` distinguish identically
named classes of different object types. Use the same grouped selector to
create, look up and remove a connection index.

```python
classes = {"src": "People", "connection": "AppearsIn", "dst": "Photos"}
target = {"src": "entity", "dst": "image"}
utils.create_connection_index(class_name=classes, property_key="id", target=target)
utils.get_indexes(class_name=classes, property_key="id", target=target)
utils.remove_connection_index(class_name=classes, property_key="id", target=target)
```

For a lookup, either dictionary can contain just the fields you want to match.

In grouped connection filters and metadata definitions, `class.src`,
`class.connection`, and `class.dst` identify the three classes. Endpoint types
go in `target.src` and `target.dst`. To count all `HasLine` connections from
`Order` objects to `LineItem` objects, pass the three names to `FindConnection`.

```json
[{"FindConnection": {
  "class": {"src": "Order", "connection": "HasLine", "dst": "LineItem"},
  "results": {"count": true}
}}]
```

To count the line items for one order, first select that order. Its reference
supplies the source class and type, so the connection query only needs the
connection name and destination class.

```json
[
  {"FindEntity": {"with_class": "Order", "constraints": ["$order_id", "==", 123], "_ref": 1}},
  {"FindConnection": {
    "src": 1,
    "class": {"connection": "HasLine", "dst": "LineItem"},
    "results": {"count": true}
  }}
]
```

A name-only filter can use `with_class` on connection commands or
`connection_class` in a traversal. Supply one class filter per selector.

This aggregate maintains the total value of each order's line items.

```json
[{"CreateAggregate": {
  "class": {"src": "Order", "connection": "HasLine", "dst": "LineItem"},
  "target": {"src": "entity", "dst": "entity"},
  "src_property": "line_total",
  "operation": "sum",
  "dst_expression": "$amount"
}}]
```

Here `dst_expression` reads `amount` from each `LineItem`, and `src_property`
names the `Order` property that receives the sum. To sum a property of the
`HasLine` connection, supply `connection_expression` as the expression.
A `GetAggregates` filter such as `{"class":{"src":"Order"}}`
returns definitions in the same format as the `CreateAggregate` body.

## Video and clip ranges

ApertureDB 1.0 includes the start of a range and excludes its stop. For
example, `Operations().interval(0, 6, 2)` selects frames 0, 2 and 4. A
subsequent `.frames([1, 2])` selects frames 2 and 4 from that result. Any
positive integer step is valid, even when it selects only the first frame.

Use `0 <= start < stop` for all clip ranges. In `ClipDataModel`, choose
`RangeType.FRAME` for zero-based frame numbers, `RangeType.FRACTION` for
fractions of the duration between 0 and 1, or `RangeType.TIME` for seconds.
The SDK rounds seconds to microseconds, so a stop of `244.3441` becomes
`00:04:04.344100`. Adjacent clips can share an endpoint without repeating
a frame.

## Loaders and model queries

Media CSV loaders need an application class:

```python
from aperturedb.ImageDataCSV import ImageDataCSV
from aperturedb.ParallelLoader import ParallelLoader

data = ImageDataCSV("images.csv", class_name="Photos")
ParallelLoader(client).ingest(data, batchsize=32)
```

Descriptor CSV `set` values name the descriptor class, and descriptor-set CSV
rows define its native vector indexes. The loader rejects graph conditions
and references on index definitions. Typed connection CSV headers use selectors
such as `entity:People@id` and `image:Photos@id`.

Model application classes use their Python model names, with an optional
`class_name` override. Specialized query wrappers honor `with_class`, and
generic builders accept type-qualified selectors. Custom `generate_query()`
implementations must emit commands for the connected server.

PyTorch and TensorFlow dataset wrappers page with `offset` and `limit`. The
query must be read-only, and `batch_size` controls each client page. Keep the
selected data fixed while iterating because writes can move records between
pages.

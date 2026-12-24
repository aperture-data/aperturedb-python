---
slug: /python_sdk/compatibility/1.0.0
sidebar_label: Connections and queries
sidebar_position: 1
---

# Connections, queries and streaming

Python SDK 1.0.2 supports ApertureDB 0.20.0 and 1.0.0. Install with
`pip install -U "aperturedb==1.0.2.*"`. The SDK detects the server before
authentication. Check `client.protocol_version` for the selected protocol.

| Server | Native transport | HTTP response | Session renewal |
| --- | --- | --- | --- |
| 0.20.0 | Hello v1 and protobuf | JSON with base64 blobs | Refresh token |
| 1.0.0 | Direct TLS and protocol v3 | Multipart with binary blobs | Sign in again |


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
iterator. The SDK supplies a version 1 result header. A transaction failure
can lack a command position and a commit outcome. In that case the SDK
returns an empty result array, sets `outcome` to `unknown`, and preserves
the server's message in `header["info"]`. Check what was saved before retrying.
Only an explicit session rejection allows automatic renewal and retry.
The `token_lifetime` option and signed tokens require server 1.0.0.

On 1.0.0, both native and HTTP connections read the declared number of UTF-8 bytes
for the result array, including surrounding whitespace. The SDK preserves
integers, including signed and unsigned 64-bit
values, as Python `int` objects. It returns numbers written with a decimal
point or exponent as Python `float` objects regardless of the process locale.
If a float overflows, the SDK raises `ProtocolError` (a subclass of `ConnectionError`),
discards the entire response and reconnects on the next query. It does not
replay the failed query. A write may already have committed.

## Locate a failed command

The returned `QueryResults` is a list with a `header` attribute. Read
`results.header` for this submission or `client.response_header` for the
most recent response. The 1.0.0 query header contains `version`, `status` and
`outcome`. Errors add `code`. If `code` is `blob_count_mismatch`, compare
`expected_blobs` and `received_blobs`.

Query status follows HTTP. A 200 means the query completed. Check each
command as well. A 4xx or 5xx explains why the query or its delivery
failed. Use `outcome` to decide what to do about writes.

| Outcome | Meaning and next action |
| --- | --- |
| `applied` | The query completed. If the result is unavailable, fetch it separately. Repeating writes can duplicate changes. |
| `rejected` | No changes were made. Correct the request or restore access before retrying. |
| `rolled_back` | Changes were undone. Earlier results and output blobs remain useful for diagnosis. |
| `unknown` | The server could not confirm whether changes were saved. Check the affected records before resubmitting. |

When the server identifies a command, the result array matches the original
order. Every slot names its command. A `null` value means no result is
available for that slot. Query errors without command results return `[]`.
The SDK derives `QueryError.command_index` from the **zero-based** position.
A lost connection may leave you without a response at all. Treat that write
as uncertain.

For example, if the second command requires a unique match and finds none,
the header can be

```json
{"version":3,"status":409,"outcome":"rolled_back","code":"unexpected_count"}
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

A generator can define `error_handler(self, error)`. Each rejected request
or unexpected command status produces one `QueryError`. A request error
without a reliable command position has no input position. Its `query` and
`blobs` contain the submitted batch. When the position is known, they contain
the original failed item. Avoid logging payloads that contain sensitive data.

For example, if inputs 0, 1 and 2 contain one, two and one commands,
`command_index=2` identifies the second command of input 1. The handler
receives `input_index=1` and `input_command_index=1`. For conditional query
sets, `set_index` identifies the transaction in the sequence. These positions
are independent of graph reference IDs such as `_ref`.

Each response callback receives only the output blobs for its input.
Use `blobs_start`, `_blob_index` and `_blobs_start` directly with that
callback's blob list. The raw response retains positions in the full
request's output. A failure's `command_index` always refers to the submitted
command array.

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

`ParallelQuery.query()` supports the same option. When a rejected or rolled-back
query identifies exactly one invalid command, unexpected match count or
schema error, the loader removes the whole affected input. It submits the
remaining independent inputs together. Each further retry must identify
another failed input.
Invalid inputs identified before submission can also be omitted.
Original indices survive omissions. The loader never retries an applied query,
a transport failure, an oversized response or an uncertain write. Dask and `ParallelQuerySet` reject the option.

`get_times()` records each attempt. `error_counter` counts failed attempts
and worker errors. Use `get_succeeded_queries()` to count successful inputs
and `get_succeeded_commands()` to count accepted commands. A request error
without command results cannot establish any successful command count,
even when the server reports `result_unavailable`.

## Stream large responses

The following example uses incremental delivery on 1.0.0.

```python
from aperturedb.CommonLibrary import create_connector

client = create_connector()
query = [{"FindImage": {"with_class": "Photos", "blobs": True}}]
with client.query_stream(query) as result:
    print(result.header, result.json)
    for index, blob in enumerate(result.blobs):
        with open(f"image-{index}.bin", "wb") as output:
            for chunk in blob.iter_chunks():
                output.write(chunk)
```

JSON metadata is available immediately. Each output blob is read when the
application advances the iterator. `blob.read()` collects one blob, while `blob.iter_chunks()` bounds
application buffering. Finish each blob before requesting another. Exhaust the
blob iterator, including for HTTP responses with no output blobs, to validate
complete framing and the closing multipart boundary. Valid JSON alone does not
mean the operation completed successfully.

Exiting the context with unread data or receiving an incomplete blob closes the
connection. Another query on that connector is rejected while its response is
active. Clone the connector for concurrent work. Late storage or encoding
failures raise `ConnectionError`. Native responses and multipart HTTP responses
support incremental delivery.
Some encoded media must materialize one object to determine its byte length.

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
metadata, progress and endpoint selectors.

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

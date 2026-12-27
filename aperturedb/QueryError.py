"""Query failures and their location in a request."""

from dataclasses import dataclass

from aperturedb.types import Blobs, Commands, IncompleteBlob


class IncompleteBlobError(Exception):
    """A partial streamed blob. The next blob can still be read."""

    def __init__(self, response: IncompleteBlob):
        self.response = response
        self.size = response["size"]
        self.successful_bytes = response["successful_bytes"]
        super().__init__(
            f"Incomplete blob ({self.successful_bytes} of {self.size} bytes)")


def is_error_status(status):
    """Only success, skipped and already existing are normal command results."""
    return type(status) is not int or not 0 <= status <= 2


def command_result(entry, index):
    """Read one command result without descending into customer data."""
    if not isinstance(entry, dict) or len(entry) != 1:
        raise ValueError(f"Expected one command result at index {index}.")
    name, detail = next(iter(entry.items()))
    if not isinstance(name, str) or not name:
        raise ValueError(f"Invalid command name at index {index}.")
    if detail is not None:
        if not isinstance(detail, dict) or type(detail.get("status")) is not int:
            raise ValueError(f"Missing command status at index {index}.")
        if ({"command_index", "outcome", "code"} & detail.keys() or
                (is_error_status(detail["status"]) and
                 (not isinstance(detail.get("info"), str) or not detail["info"].strip()))):
            raise ValueError(f"Invalid result at index {index}.")
    return name, detail


@dataclass(frozen=True, slots=True)
class QueryInput:
    """One independent group of commands and its input blobs."""
    index: int | None
    query: Commands
    blobs: Blobs

    def validate(self, set_index=None):
        """Check one input before combining its commands and blobs with others."""
        def invalid(info, local=None):
            return QueryError({"info": info},
                              item=self, input_command_index=local, set_index=set_index)

        if not isinstance(self.query, (list, tuple)) or not self.query:
            raise invalid("Each input needs a nonempty array of commands.")
        if not isinstance(self.blobs, (list, tuple)):
            raise invalid("Provide the input files as an array of blobs.")

        expected = 0
        for local, command in enumerate(self.query):
            if not isinstance(command, dict) or len(command) != 1:
                raise invalid(
                    "Each command must be an object with one command name.", local)
            name, body = next(iter(command.items()))
            if not isinstance(name, str) or not isinstance(body, dict):
                raise invalid(
                    "Use a command name and an object of parameters.", local)
            if name in ("AddImage", "AddVideo", "AddBlob"):
                expected += "url" not in body
            elif name in ("FindDescriptor", "FindDescriptorBatch"):
                expected += "k_neighbors" in body
            elif name in ("AddDescriptor", "ClassifyDescriptor"):
                expected += 1

        # A combined count cannot detect a missing blob in one input and an
        # extra in another. That would silently attach data to the wrong row.
        if len(self.blobs) != expected:
            raise invalid(
                f"Expected {expected} input blobs but received {len(self.blobs)}.")


class QueryError(Exception):
    """A request error, an unexpected command result or a failed output blob.

    All indices are zero-based. `command_index` addresses the submitted request.
    `blob_index` addresses the full response's output blobs when delivery fails.
    For a failed upload, `response["blob_index"]` identifies the input blob.
    `input_index` identifies the generator item and `input_command_index` the
    command within that item. An unattributed request error has no indices.
    `query` and `blobs` hold the original item when known, or the entire
    submitted request otherwise. They are never included in the message.
    """

    def __init__(self, detail, *, command_index=None, blob_index=None, item=None,
                 input_command_index=None, set_index=None):
        self.status = detail.get("status")
        self.query_status = None
        self.outcome = None
        self.code = detail.get("code")
        self.info = detail.get("info", "")
        self.response = detail
        if not is_error_status(self.status) and not self.info:
            self.info = f"Unexpected command status {self.status}."
        self.command_index = command_index
        self.blob_index = blob_index
        self.set_index = set_index
        self.input_index = item.index if item else None
        self.input_command_index = input_command_index
        self.query = item.query if item else None
        self.blobs = item.blobs if item else None
        self.command = None
        if item and input_command_index is not None:
            command = item.query[input_command_index]
            if isinstance(command, dict) and len(command) == 1:
                self.command = next(iter(command))

        super().__init__(detail)

    def __repr__(self):
        return f"{type(self).__name__}({str(self)!r})"

    def __str__(self):
        fields = []
        if self.status is not None:
            fields.append(f"status={self.status}")
        for field in ("query_status", "outcome", "code", "command_index", "blob_index", "input_index", "input_command_index", "set_index"):
            value = getattr(self, field)
            if value is not None:
                fields.append(f"{field}={value}")
        message = ("Result preparation failed" if self.outcome == "stalled"
                   else f"{self.command or 'Query'} failed")
        if fields:
            message += f" ({', '.join(fields)})"
        if self.info:
            message += f": {self.info}"
        return message

    @classmethod
    def from_header(cls, header, **kwargs):
        code = header["code"]
        messages = {
            "unsupported_version": "The server does not support the requested protocol version.",
            "invalid_request": "Check the request format.",
            "invalid_query": "Check the query structure and command combination.",
            "malformed_query": "Send a valid JSON array of commands.",
            "token_expired": "Your session has expired.",
            "unauthenticated": "Authentication is required.",
            "forbidden": "You do not have permission to execute this query.",
            "input_unavailable": "A required upload failed or was incomplete.",
            "result_too_large": "Request fewer records, properties or files.",
            "result_unavailable": "The result is unavailable.",
            "write_unconfirmed": "Check whether your changes were saved before retrying.",
            "unavailable": "The database is temporarily unavailable."
        }
        if code == "blob_count_mismatch":
            message = (f"Expected {header['expected_blobs']} blobs, "
                       f"received {header['received_blobs']}.")
        else:
            message = messages.get(
                code, code.replace("_", " ").capitalize() + ".")
        detail = {"code": code, "info": header.get("info", message)}
        if "command_status" in header:
            detail["status"] = header["command_status"]
        return cls(detail, **kwargs).with_header(header)

    def with_header(self, header):
        self.query_status = header["status"]
        self.outcome = header["outcome"]
        self.code = self.code or header.get("code")
        if self.outcome == "stalled":
            self.info = (f"{self.response.get('info', '')} The query executed and any writes committed. "
                         "Retrieve results separately. Do not repeat the write.").strip()
        return self

    @classmethod
    def request_errors(cls, results, request, inputs, set_index=None):
        """Map only aligned, named command failures to their original input."""
        header = results.header
        if results and (not isinstance(request.query, (list, tuple)) or
                        len(request.query) != len(results) or any(
                            not isinstance(command, dict) or not isinstance(entry, dict) or
                            command.keys() != entry.keys() for command, entry in zip(request.query, results))):
            return [cls({"info": "The results do not match the submitted commands."},
                        item=request, set_index=set_index).with_header(header)]
        errors = []
        start = 0
        for item in inputs:
            if start >= len(results) or not isinstance(item.query, (list, tuple)):
                break
            for local, _ in enumerate(item.query):
                index = start + local
                if index >= len(results):
                    break
                _, detail = command_result(results[index], index)
                if detail is not None and is_error_status(detail["status"]):
                    errors.append(cls(detail, command_index=index, item=item,
                                      input_command_index=local, set_index=set_index).with_header(header))
            start += len(item.query)
        return errors or [cls.from_header(header, item=request, set_index=set_index)]

    @classmethod
    def request_error(cls, results, request, inputs, set_index=None):
        return cls.request_errors(results, request, inputs, set_index)[0]

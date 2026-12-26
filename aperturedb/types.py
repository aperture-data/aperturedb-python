"""Public command, result and blob types."""

from typing import List, Dict, Any, Literal, TypedDict

Command = Dict[str, Any]
Blob = bytes
Commands = List[Command]  # aka Query, but that's also a class name
Blobs = List[Blob]
CommandResponses = List[Dict]

Image = bytes
Video = bytes
Descriptor = bytes


class BlobError(TypedDict):
    """An output blob that the server could not deliver."""

    status: Literal[-1]
    info: str


class IncompleteBlob(BlobError):
    """A blob whose transfer started before the server encountered an error."""

    successful_bytes: int
    size: int


OutputBlobs = List[Blob | BlobError | IncompleteBlob]


class QueryResults(list):
    """Ordered command results and the query metadata for this exact submission."""

    def __init__(self, results, header):
        super().__init__(results)
        self.header = header

    def __getitem__(self, key):
        result = super().__getitem__(key)
        if isinstance(key, slice):
            # A batch callback must see the query outcome even when its own
            # commands all succeeded. Isolate its header from other callbacks.
            return QueryResults(result, self.header.copy())
        return result

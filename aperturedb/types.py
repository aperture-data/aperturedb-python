"""Public command, result and blob types."""

from dataclasses import dataclass
from typing import List, Dict, Any, Literal, Sequence, TypedDict

Command = Dict[str, Any]
Blob = bytes
Commands = List[Command]  # aka Query, but that's also a class name
Blobs = List[Blob]
CommandResponses = List[Dict]

Image = bytes
Video = bytes
Descriptor = bytes


@dataclass(frozen=True, slots=True)
class UploadError:
    """An input slot whose contents could not be read. Requires protocol v4."""

    info: str

    def __post_init__(self):
        if not isinstance(self.info, str) or not self.info:
            raise ValueError("UploadError requires a nonempty message")


@dataclass(frozen=True, slots=True)
class PartialUpload:
    """A valid byte prefix and the intended total upload size. Requires v4."""

    data: bytes
    size: int

    def __post_init__(self):
        if not isinstance(self.data, bytes):
            raise TypeError("PartialUpload data must be bytes")
        if type(self.size) is not int or not len(self.data) < self.size < (1 << 63):
            raise ValueError(
                "PartialUpload size must exceed the prefix length and fit a signed 64-bit integer")


InputBlob = Blob | bytearray | memoryview | UploadError | PartialUpload
InputBlobs = Sequence[InputBlob]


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

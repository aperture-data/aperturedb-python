from copy import deepcopy
from typing import Callable, List, Optional, Tuple, Iterator

from aperturedb.CommonLibrary import response_blob_offsets, response_slice
from aperturedb.QueryError import QueryError, QueryInput, is_error_status
from aperturedb.types import QueryResults
import logging

logger = logging.getLogger(__name__)


class SymbolicBatcher:
    """This class is a lightweight way to run batches of commands
    to ApertureDB. It handles symbolic references and
    automatically flushes the batch when it reaches a certain size.
    It allows for a prolog and epilog to be run before and after
    the batch, respectively. The prolog and epilog are functions
    that return an additional list of commands to be run at the start
    and end of the batch. The prolog and epilog are run in the
    context of the batch, so they can use the same symbolic references.
    """

    def __init__(
        self,
        execute_query: Callable[[List[dict], List[bytes]], Tuple[QueryResults, List[bytes]]],
        batch_size: int = 100,
        prolog: Optional[Callable[[], List[dict]]] = None,
        epilog: Optional[Callable[[], List[dict]]] = None,
    ):
        self.execute_query = execute_query
        self.batch_size = batch_size
        self.prolog_fn = prolog or (lambda: [])
        self.epilog_fn = epilog or (lambda: [])

        self._commands: List[dict] = []
        self._response_handlers: List[Tuple[int, int, Callable]] = []
        self._blobs: List[bytes] = []
        self._ref_map: dict[str, int] = {}
        self._ref_counter = 1

    def empty(self) -> bool:
        """Returns True if the batch is empty."""
        return not self._commands

    def add(self,
            items: Iterator[dict],
            blobs: Optional[Iterator[bytes]] = None,
            response_handler=None):

        item = QueryInput(None, list(items), list(blobs)
                          if blobs is not None else [])
        item.validate()
        start = len(self._commands)
        self._commands.extend(item.query)
        self._blobs.extend(item.blobs)
        if response_handler is not None:
            self._response_handlers.append(
                (start, len(self._commands), response_handler))

        if len(self._commands) >= self.batch_size:
            self.flush()

    def flush(self):
        if self.empty():
            return

        logger.info("Flushing %d commands", len(self._commands))

        # Detach the pending work before sending. A failed delivery or callback
        # must never turn a later flush into an implicit retry of these writes.
        pending, self._commands = self._commands, []
        inputs, self._blobs = self._blobs, []
        handlers, self._response_handlers = self._response_handlers, []
        self._ref_map.clear()
        self._ref_counter = 1
        prolog = self.prolog_fn()
        commands = [self._resolve_refs_in_command(deepcopy(command))
                    for command in [*prolog, *pending, *self.epilog_fn()]]
        results, blobs = self.execute_query(commands, inputs)
        request = QueryInput(None, commands, inputs)
        if results.header["status"] != 200:
            raise QueryError.request_error(
                results, request, [request])
        offsets = response_blob_offsets(request, results, blobs)
        for index, result in enumerate(results):
            detail = next(iter(result.values()))
            if is_error_status(detail["status"]):
                raise QueryError(detail, command_index=index, item=request,
                                 input_command_index=index).with_header(results.header)

        for start, stop, response_handler in handlers:
            response_handler(*response_slice(
                results, blobs, offsets, len(prolog) + start, len(prolog) + stop))

        logger.info("Flushed %d commands", len(commands))

    def _assign_ref(self, obj: dict, field: str) -> None:
        if field not in obj:
            return
        if not isinstance(obj[field], str):
            logger.error(
                f"Numeric ref ({obj}, {field}) not allowed")
            raise ValueError(
                f"Numeric ref ({obj}, {field}) not allowed")
        symbol = obj[field]
        ref = self._ref_counter
        self._ref_counter += 1
        self._ref_map[symbol] = ref
        obj[field] = ref

    def _lookup_ref(self, obj: dict, field: str) -> None:
        if field not in obj:
            return
        if not isinstance(obj[field], str):
            logger.error(
                f"Numeric ref ({obj}, {field}) not allowed")
            raise ValueError(
                f"Numeric ref ({obj}, {field}) not allowed")
        symbol = obj[field]
        if symbol not in self._ref_map:
            logger.error(
                f"Symbolic reference '{symbol}' not assigned yet")
            raise ValueError(f"Symbolic reference '{symbol}' not assigned yet")
        obj[field] = self._ref_map[symbol]

    def _resolve_refs_in_command(self, command):
        assert isinstance(command, dict)
        command_name = next(iter(command))
        command_body = command[command_name]

        self._assign_ref(command_body, "_ref")
        for x in ["is_connected_to", "connect"]:
            if x in command_body:
                self._lookup_ref(command_body[x], "ref")
        if command_name == "AddConnection":
            for x in ["src", "dst"]:
                self._lookup_ref(command_body, x)
        return command

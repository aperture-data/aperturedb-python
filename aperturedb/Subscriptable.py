from copy import copy


def _for_client(generator, client):
    """Select server-specific SDK generators before sampling or creating indexes."""
    if isinstance(generator, (Subscriptable, Wrapper)):
        return generator._for_client(client)
    return generator


class Wrapper:
    """Materialized slice with the originating generator's callback positions."""

    def __init__(self, source, selection):
        self._positions = range(len(source))[selection]
        self.list = source._getitems(self._positions)
        self.response_handler = getattr(source, "response_handler", None)
        self.strict_response_validation = getattr(
            source, "strict_response_validation", False)
        self.blobs_relative_to_csv = getattr(
            source, "blobs_relative_to_csv", False)
        self.error_handler = getattr(source, "error_handler", None)
        self._source = source
        # A transformer may already be operating on a source slice.
        indices = getattr(source, "_input_indices", None)
        self._input_indices = self._positions if indices is None else indices[selection]

    def _for_client(self, client):
        source = _for_client(self._source, client)
        if source is self._source:
            return self
        # Materialized SDK rows must be generated in the selected command format.
        result = copy(self)
        result._source = source
        result.list = source._getitems(self._positions)
        return result

    def __len__(self):
        return len(self.list)

    def __getitem__(self, i):
        if isinstance(i, slice):
            result = copy(self)
            result.list = self.list[i]
            result._positions = self._positions[i]
            result._input_indices = self._input_indices[i]
            return result
        return self.list[i]

    def get_indices(self):
        if len(self) and hasattr(self._source, "get_indices"):
            return self._source.get_indices()
        return {}


class Subscriptable():
    """
    The base class to use for Data/Generators and such collection types.
    """

    # SDK command generators opt in with False for offline 1.0 generation.
    _legacy = None

    def _for_client(self, client):
        if self._legacy is None:
            return self
        from aperturedb.ServerCompatibility import is_legacy
        legacy = is_legacy(client)
        if legacy == self._legacy:
            return self
        result = copy(self)
        result._legacy = legacy
        return result

    def __getitem__(self, subscript):
        if isinstance(subscript, slice):
            return Wrapper(self, subscript)

        if subscript < len(self):
            return self.getitem(subscript)
        raise StopIteration()

    def getitem(self, subscript):
        raise Exception("To be implemented in subclass")

    def _getitems(self, indices):
        return [self.getitem(i) for i in indices]

    def __iter__(self):
        self.ind = 0
        return self

    def __next__(self):
        if self.ind >= len(self):
            raise StopIteration
        else:
            r = self.getitem(self.ind)
            self.ind += 1
            return r

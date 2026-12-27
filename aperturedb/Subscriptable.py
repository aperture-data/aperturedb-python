class Wrapper:
    """Materialized slice with the originating generator's callback positions."""

    def __init__(self, items, source, indices):
        self.list = items
        self.response_handler = getattr(source, "response_handler", None)
        self.strict_response_validation = getattr(
            source, "strict_response_validation", False)
        self.blobs_relative_to_csv = getattr(
            source, "blobs_relative_to_csv", False)
        self.error_handler = getattr(source, "error_handler", None)
        if isinstance(source, Wrapper):
            source = source._source
        self._source = source
        self._input_indices = indices

    def __len__(self):
        return len(self.list)

    def __getitem__(self, i):
        if isinstance(i, slice):
            return Wrapper(self.list[i], self, self._input_indices[i])
        return self.list[i]

    def get_indices(self):
        if len(self) and hasattr(self._source, "get_indices"):
            return self._source.get_indices()
        return {}


class Subscriptable():
    """
    The base class to use for Data/Generators and such collection types.
    """

    def __getitem__(self, subscript):
        if isinstance(subscript, slice):
            positions = range(len(self))
            # A transformer may already be operating on a source slice.
            source = getattr(self, "_input_indices", positions)
            return Wrapper(self._getitems(positions[subscript]), self, source[subscript])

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

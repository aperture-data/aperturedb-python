"""Offset/limit paging for the PyTorch and TensorFlow dataset wrappers."""
from copy import deepcopy


class DatasetPaging:
    def __init__(self, query, command_idx, command_name, batch_size):
        if type(batch_size) is not int or batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")
        self.query = query
        self.command_idx = command_idx
        self.command_name = command_name
        self.batch_size = batch_size
        params = query[command_idx][command_name]
        self.offset = params.get("offset", 0)
        self.limit = params.get("limit")
        if any(not next(iter(command)).startswith(("Find", "Get")) for command in query):
            raise ValueError("Dataset paging requires a read-only query")
        if params.get("batch"):
            raise ValueError(
                "Cached batch paging is not supported; use batch_size")
        params.pop("batch", None)
        if type(self.offset) is not int or self.offset < 0:
            raise ValueError("Dataset offset must be a nonnegative integer")
        if self.limit is not None and (type(self.limit) is not int or self.limit < 0):
            raise ValueError("Dataset limit must be a nonnegative integer")

    def count_query(self):
        query = deepcopy(self.query)
        params = query[self.command_idx][self.command_name]
        params.pop("offset", None)
        params.pop("limit", None)
        params["blobs"] = False
        params["results"] = {"count": True}
        return query

    def total(self, response):
        total = max(0, response.get("count", 0) - self.offset)
        return min(total, self.limit) if self.limit is not None else total

    def page(self, batch_idx, total):
        params = self.query[self.command_idx][self.command_name]
        start = batch_idx * self.batch_size
        params["offset"] = self.offset + start
        params["limit"] = min(self.batch_size, total - start)

    def sample_query(self):
        query = deepcopy(self.query)
        params = query[self.command_idx][self.command_name]
        params["blobs"] = False
        params["offset"] = self.offset
        params["limit"] = 1
        return query

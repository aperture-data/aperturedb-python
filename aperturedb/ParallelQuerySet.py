"""Run conditional sequences of transactions for independent generator rows."""

import operator

from aperturedb.CommonLibrary import QueryBatch
from aperturedb.ParallelQuery import ParallelQuery
from aperturedb.QueryError import QueryInput


_OPERATORS = {"==": operator.eq, "!=": operator.ne,
              ">": operator.gt, "<": operator.lt}


def _commands(step, results):
    """Resolve one row's conditions using only its preceding results."""
    if isinstance(step, list) and step and isinstance(step[0], dict):
        if "results" in step[0] or "apply" in step[0]:
            conditions, step = step
            for previous, tests in conditions.get("results", {}).items():
                if type(previous) is not int or not 0 <= previous < len(results):
                    raise ValueError(
                        "A condition must refer to an earlier query set")
                group = results[previous]
                if group is None:
                    return None
                if len(group) != 1:
                    raise ValueError(
                        "Conditions require a single command in the referenced set")
                detail = next(iter(group[0].values()))
                for key, (operation, value) in tests.items():
                    if operation not in _OPERATORS:
                        raise ValueError(
                            f"Unknown condition operator {operation}")
                    if not _OPERATORS[operation](detail[key], value):
                        return None
    return step if isinstance(step, list) else [step]


class ParallelQuerySet(ParallelQuery):
    """Execute a sequence of conditional transactions over a batch of inputs.

    Each set is submitted separately. Its success can affect which inputs
    participate in later sets. A failure never replays an earlier set.
    """

    _supports_retries = False

    def do_batch(self, client, batch_start, data):
        rows = {}
        for index, (queries, blobs) in self._indexed_inputs(batch_start, data):
            steps, = queries
            if not isinstance(steps, list) or not steps:
                raise ValueError(
                    "Each input must provide a nonempty list of query sets")
            if blobs and isinstance(blobs[0], list):
                inputs, = blobs
                if len(inputs) != len(steps):
                    raise ValueError(
                        "Each query set requires its own list of blobs")
            else:
                inputs = [blobs] + [[] for _ in steps[1:]]
            rows[index] = steps, inputs

        set_count = len(next(iter(rows.values()))[0])
        if any(len(steps) != set_count for steps, _ in rows.values()):
            raise ValueError("Inputs must have the same number of query sets")
        history = {index: [] for index in rows}
        failed = set()
        succeeded = existed = 0
        for stage in range(set_count):
            items = []
            for index, (steps, blobs) in rows.items():
                if index in failed:
                    continue
                commands = _commands(steps[stage], history[index])
                if commands is None:
                    history[index].append(None)
                else:
                    items.append(QueryInput(index, commands, blobs[stage]))
            if not items:
                continue

            batch = QueryBatch(items, set_index=stage)
            result, response = self._execute(client, batch)
            succeeded += batch.succeeded_commands
            existed += batch.objects_existed
            failed.update(batch.failed)
            if self.dry_run:
                break
            if result == 1:
                # Only the inputs submitted in this transaction failed. Rows
                # that skipped it may still have work in a subsequent set.
                continue
            start = 0
            for item in items:
                end = start + len(item.query)
                history[item.index].append(response[start:end])
                start = end

        self.actual_stats.append({"succeeded_queries": len(rows) - len(failed),
                                  "succeeded_commands": succeeded,
                                  "objects_existed": existed})

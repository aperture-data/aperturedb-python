"""The workflow logger must surface query failures without resubmitting."""

from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from aperturedb.QueryError import QueryError
from aperturedb.types import QueryResults
from aperturedb_workflows import userlog


@pytest.mark.parametrize("response, index, code", [
    (QueryResults([], {"version": 3, "status": 500, "outcome": "unknown",
                       "code": "write_unconfirmed"}), None, "write_unconfirmed"),
    ([{"UserLogMessage": {"status": 4,
                          "info": "Result too large."}}], 0, None),
])
def test_query_failure_is_not_lost(response, index, code):
    db = Mock()
    db.query.return_value = response, []
    with patch.object(userlog, "create_connector", return_value=db), pytest.raises(QueryError) as failure:
        userlog.main(SimpleNamespace(level="INFO", text=["log", "entry"]))
    assert failure.value.command_index == index
    assert failure.value.code == code
    db.query.assert_called_once_with(
        [{"UserLogMessage": {"type": "INFO", "text": "log entry"}}], [])
    db.close.assert_called_once_with()

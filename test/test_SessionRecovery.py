"""Session recovery tests that do not require a running database."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import json
import time

import pytest

from aperturedb.Connector import Connector, Session
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.QueryError import QueryError
from aperturedb.types import QueryResults


OK = {"version": 4, "status": 200, "outcome": "completed"}
REJECTED = QueryResults([], {"version": 4, "status": 401, "outcome": "rejected",
                             "code": "unauthenticated"})
EXPIRED = QueryResults([], {**REJECTED.header, "code": "token_expired"})


def login_failure(message):
    return QueryResults([{"Authenticate": {"status": -1, "info": message}}], REJECTED.header)


QUERY = [{"AddEntity": {"class": "SessionRecovery"}}]
SUCCESS = QueryResults([{"AddEntity": {"status": 0}}], OK)
LOGIN = [{"Authenticate": {"username": "alice", "password": "password"}}]


def session(token="old"):
    return Session(token, 3600, time.time())


def authenticated(token="new"):
    return QueryResults([{"Authenticate": {"status": 0, "token": token}}], OK)


def connected_clients(monkeypatch):
    """Make every connector, clones included, appear connected."""

    def connected(self, details=None):
        self.connected = True
    monkeypatch.setattr(Connector, "_ensure_connection", connected)


@pytest.fixture(params=[Connector, ConnectorRest], ids=["TCP", "REST"])
def connector(request, monkeypatch):
    connected_clients(monkeypatch)
    client = request.param(user="alice", password="password")
    client.shared_data.session = session()
    client.authenticated = True
    yield client
    client.close()


@pytest.mark.parametrize("rejection", [REJECTED, EXPIRED],
                         ids=["unauthenticated", "expired"])
def test_revoked_token_is_replaced_before_local_expiry(
        connector, monkeypatch, rejection):
    calls = []
    shared_lock = connector.shared_data.lock

    def query(q, blobs=None):
        command = next(iter(q[0]))
        session = connector.shared_data.session
        calls.append(
            (command, None if session is None else session.session_token))
        if command == "Authenticate":
            assert q == LOGIN
            return authenticated(), []
        return (rejection if len(calls) == 1 else SUCCESS), []

    assert connector.shared_data.session.valid()
    monkeypatch.setattr(connector, "_query", query)
    assert connector.query(QUERY) == (SUCCESS, [])
    assert calls == [("AddEntity", "old"), ("Authenticate", None),
                     ("AddEntity", "new")]
    assert connector.shared_data.lock is shared_lock


@pytest.mark.parametrize("failure, expected", [(login_failure("Login failed"), 0), (REJECTED, None)])
def test_login_error_position_excludes_credentials(connector, monkeypatch, failure, expected):
    monkeypatch.setattr(connector, "_query", lambda *a, **kw: (failure, []))
    with pytest.raises(QueryError) as caught:
        connector._authenticate("alice", password="private!")
    assert caught.value.command_index == expected
    assert caught.value.command == ("Authenticate" if expected == 0 else None)
    assert caught.value.query_status == 401
    assert "private!" not in repr(caught.value.query)


def test_login_command_failure_preserves_header(connector, monkeypatch):
    failure = QueryResults([{"Authenticate": {
        "status": -1, "info": "Result unavailable."}}], OK)
    monkeypatch.setattr(connector, "_query", lambda *a, **kw: (failure, []))
    with pytest.raises(QueryError) as caught:
        connector._authenticate("alice", password="private!")
    error = caught.value
    assert error.query_status == 200
    assert error.outcome == "completed"
    assert error.status == -1
    assert error.command_index == 0
    assert "private!" not in repr(error.query)


@pytest.mark.parametrize("result, blobs", [
    ({"status": 1}, []),
    ({"status": 2}, []),
    ({"status": 0, "command_index": 1}, []),
    ({"status": 0, "code": "unauthenticated"}, []),
    ({"status": False}, []),
    ({"status": 0}, [b"unexpected"]),
])
def test_invalid_login_never_installs_a_token(connector, monkeypatch, result, blobs):
    from aperturedb._query_wire import ProtocolError

    session = connector.shared_data.session
    reply = QueryResults(
        [{"Authenticate": {**result, "token": "unexpected"}}], OK)
    monkeypatch.setattr(connector, "_query", lambda *a, **kw: (reply, blobs))
    with pytest.raises(ProtocolError):
        connector._authenticate("alice", password="private!")
    assert connector.shared_data.session is session


def test_failed_login_does_not_retry_original_query(connector, monkeypatch):
    calls = []

    def query(q, blobs=None):
        command = next(iter(q[0]))
        calls.append(command)
        if command == "Authenticate":
            return login_failure("Password reset"), []
        return REJECTED, []

    monkeypatch.setattr(connector, "_query", query)
    with pytest.raises(QueryError, match="Password reset") as caught:
        connector.query(QUERY)
    assert caught.value.command_index == 0
    assert caught.value.command == "Authenticate"
    assert "password" not in repr(caught.value.query)
    assert calls == ["AddEntity", "Authenticate"]
    assert connector.shared_data.session is None


@pytest.mark.parametrize("response", [
    QueryResults([], dict(REJECTED.header, code="forbidden", status=403)),
    QueryResults([], dict(REJECTED.header, code="write_unconfirmed",
                 status=500, outcome="unknown")),
    QueryResults([], dict(REJECTED.header, code="result_unavailable",
                 status=500, outcome="stalled")),
    QueryResults([], dict(REJECTED.header, code="input_unavailable",
                 status=422, outcome="blocked")),
    QueryResults([], dict(REJECTED.header, outcome="rolled_back")),
    QueryResults([], dict(REJECTED.header, outcome="failed")),
    QueryResults(
        [{"AddEntity": {"status": -1, "info": "Token expired."}}], OK),
    QueryResults([{"AddEntity": {"status": 0}}], EXPIRED.header),
    QueryResults([{"AddEntity": None}], EXPIRED.header),
])
def test_only_transaction_authentication_rejection_is_retried(
        connector, monkeypatch, response):
    calls = []

    def query(q, blobs=None):
        calls.append(q)
        return response, []

    monkeypatch.setattr(connector, "_query", query)
    assert connector.query(QUERY) == (response, [])
    assert calls == [QUERY]


@pytest.mark.parametrize("serialized", [False, True], ids=["object", "json"])
@pytest.mark.parametrize("state", ["valid", "expired", "missing"])
def test_explicit_authentication_failure_is_not_retried(
        connector, monkeypatch, serialized, state):
    calls = []
    if state == "expired":
        connector.shared_data.session.session_token_ttl = 0
    elif state == "missing":
        connector.shared_data.session = None
    original = connector.shared_data.session
    query = [{"Authenticate": {}}]
    if serialized:
        query = json.dumps(query)

    def rejected(q, blobs=None):
        calls.append(q)
        return REJECTED, []

    monkeypatch.setattr(connector, "_query", rejected)
    assert connector.query(query) == (REJECTED, [])
    assert calls == [query]
    assert connector.shared_data.session is original


def test_query_failure_does_not_trigger_session_recovery(
        connector, monkeypatch):
    calls = []

    def query(q, blobs=None):
        calls.append(q)
        raise OSError("Response lost after possible commit")

    monkeypatch.setattr(connector, "_query", query)
    connector.response = [{"AddEntity": {"status": 0}}]
    connector.blobs = [b"previous"]
    with pytest.raises(OSError, match="possible commit"):
        connector.query(QUERY)
    assert calls == [QUERY]
    assert not connector.last_query_ok()
    assert connector.get_response() is None and connector.get_blobs() == []


def test_original_query_is_retried_at_most_once(connector, monkeypatch):
    calls = []

    def query(q, blobs=None):
        command = next(iter(q[0]))
        calls.append(command)
        if command == "Authenticate":
            return authenticated(), []
        return REJECTED, []

    monkeypatch.setattr(connector, "_query", query)
    assert connector.query(QUERY) == (REJECTED, [])
    assert calls == ["AddEntity", "Authenticate", "AddEntity"]


def test_session_renewed_by_clone_is_reused(connector, monkeypatch):
    calls = []
    clone = connector.clone()

    def query(q, blobs=None):
        calls.append(q)
        assert q == QUERY
        if len(calls) == 1:
            # The other connector logged in again while this query was in flight.
            clone.shared_data.session = session("from-clone")
            return REJECTED, []
        assert connector.shared_data.session.session_token == "from-clone"
        return SUCCESS, []

    monkeypatch.setattr(connector, "_query", query)
    assert connector.query(QUERY) == (SUCCESS, [])
    assert calls == [QUERY, QUERY]
    clone.close()


@pytest.mark.parametrize("expired", [False, True])
def test_concurrent_clones_renew_shared_session_once(
        connector, monkeypatch, expired):
    clone = connector.clone()
    rejected = connector.shared_data.session
    if expired:
        rejected.session_token_ttl = 0
    barrier = Barrier(2)
    calls = []
    shared_lock = connector.shared_data.lock

    def query(q, blobs=None):
        calls.append(q)
        assert q == LOGIN
        return authenticated(), []

    monkeypatch.setattr(connector, "_query", query)
    monkeypatch.setattr(clone, "_query", query)

    def renew(client):
        barrier.wait(timeout=5)
        client._renew_session(None if expired else rejected)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(renew, client) for client in (connector, clone)]
        for future in futures:
            future.result(timeout=5)

    assert len(calls) == 1
    assert connector.shared_data.session is clone.shared_data.session
    assert connector.shared_data.lock is shared_lock
    clone.close()


def test_concurrent_initial_logins_share_lock(connector, monkeypatch):
    connector.shared_data.session = None
    connector.authenticated = False
    clone = connector.clone()
    shared_lock = connector.shared_data.lock
    barrier = Barrier(2)
    calls = []

    def query(q, blobs=None):
        calls.append(q)
        return authenticated(), []

    monkeypatch.setattr(connector, "_query", query)
    monkeypatch.setattr(clone, "_query", query)

    def login(client):
        barrier.wait(timeout=5)
        client.authenticate(client.shared_data, "alice", "password", "")

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(login, client) for client in (connector, clone)]
        for future in futures:
            future.result(timeout=5)

    assert calls == [LOGIN]
    assert connector.shared_data.lock is shared_lock
    assert connector.shared_data.session is clone.shared_data.session
    clone.close()


def test_failed_renewal_does_not_send_original_query(
        connector, monkeypatch):
    calls = []
    connector.shared_data.session.session_token_ttl = 0

    def query(q, blobs=None):
        calls.append(q)
        return login_failure("Unexpected server response"), []

    monkeypatch.setattr(connector, "_query", query)
    with pytest.raises(Exception, match="Unexpected server response"):
        connector.query(QUERY)
    assert calls == [LOGIN]
    assert connector.shared_data.session is None


def test_clone_recovers_after_another_clone_failed_login(connector, monkeypatch):
    clone = connector.clone()
    clone.authenticated = True
    calls = []

    def failed_query(q, blobs=None):
        if "Authenticate" in q[0]:
            return login_failure("Login failed"), []
        return REJECTED, []

    monkeypatch.setattr(connector, "_query", failed_query)
    with pytest.raises(Exception, match="Login failed"):
        connector.query(QUERY)
    assert clone.shared_data.session is None

    def successful_query(q, blobs=None):
        command = next(iter(q[0]))
        calls.append(command)
        if command == "Authenticate":
            return authenticated(), []
        return SUCCESS, []

    monkeypatch.setattr(clone, "_query", successful_query)
    assert clone.query(QUERY) == (SUCCESS, [])
    assert calls == ["Authenticate", "AddEntity"]
    assert connector.shared_data.session is clone.shared_data.session
    clone.close()


def test_retry_preserves_query_and_blobs(connector, monkeypatch):
    query = [{"AddBlob": {}}]
    blobs = [b"original blob"]
    response = QueryResults([{"AddBlob": {"status": 0}}], OK)
    calls = []

    def send(q, blob_array=None):
        if "Authenticate" in q[0]:
            return authenticated(), []
        calls.append((q, blob_array))
        assert q is query
        assert blob_array is blobs
        return (REJECTED if len(calls) == 1 else response), []

    monkeypatch.setattr(connector, "_query", send)
    assert connector.query(query, blobs) == (response, [])
    assert len(calls) == 2


@pytest.mark.parametrize("expired", [False, True])
def test_disabled_authentication_does_not_renew(connector, monkeypatch, expired):
    connector.should_authenticate = False
    if expired:
        connector.shared_data.session.session_token_ttl = 0
    original = connector.shared_data.session
    calls = []

    def send(q, blobs=None):
        calls.append(q)
        return REJECTED, []

    monkeypatch.setattr(connector, "_query", send)
    assert connector.query(QUERY) == (REJECTED, [])
    assert calls == [QUERY]
    assert connector.shared_data.session is original


def test_clone_clearing_session_before_send_does_not_prevent_recovery(
        connector, monkeypatch):
    original_authenticate = connector.authenticate
    calls = []

    def authenticate(*args, **kwargs):
        prepared = original_authenticate(*args, **kwargs)
        # Another clone starts reauthentication after this request is prepared.
        connector.shared_data.session = None
        return prepared

    def send(q, blobs=None):
        calls.append(q)
        assert q == QUERY
        if len(calls) == 1:
            # The request went out without a token; the clone has since logged in.
            connector.shared_data.session = session("from-clone")
            return REJECTED, []
        assert connector.shared_data.session.session_token == "from-clone"
        return SUCCESS, []

    monkeypatch.setattr(connector, "authenticate", authenticate)
    monkeypatch.setattr(connector, "_query", send)
    assert connector.query(QUERY) == (SUCCESS, [])
    assert calls == [QUERY, QUERY]

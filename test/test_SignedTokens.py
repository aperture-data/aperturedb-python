"""Signed-token login against ApertureDB 1.0 (hello v2), without a database."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from aperturedb.Configuration import Configuration
from aperturedb.Connector import Connector, UnauthenticatedException
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb._query_wire import (
    HELLO_VERSION, LEGACY_HELLO_VERSION, buffered_response)


QUERY = [{"FindEntity": {"results": {"count": True}}}]
SUCCESS = [{"FindEntity": {"status": 0, "count": 0}}]
EXPIRED = {"status": -1, "code": "token_expired", "info": "Token expired"}
REJECTED = {"status": -1, "code": "unauthenticated", "info": "Bad signature"}


def negotiated(monkeypatch, version):
    """Make every connector, clones included, report this hello version."""

    def connected(self, details=None):
        self.connected = True
        self._hello_version = version
    monkeypatch.setattr(Connector, "_ensure_connection", connected)


class FakeServer:
    """Issues numbered signed tokens and records (command, token) per request."""

    def __init__(self, monkeypatch, *clients, replies=()):
        self.calls = []
        self.logins = []
        self.replies = list(replies)
        for client in clients:
            self.bind(monkeypatch, client)

    def answer(self, client, q):
        command = next(iter(q[0]))
        session = client.shared_data.session
        self.calls.append(
            (command, None if session is None else session.session_token))
        if command == "Authenticate":
            self.logins.append(q[0][command])
            token = f"adbs_{len(self.logins)}"
            return [{command: {"status": 0, "token": token}}]
        return self.replies.pop(0) if self.replies else SUCCESS

    def bind(self, monkeypatch, client):
        def query(q, blobs=None, try_resume=True):
            if "Authenticate" in q[0]:
                assert not try_resume
            return self.answer(client, q), []

        def stream(q, blobs=None):
            return buffered_response(self.answer(client, q), [], lambda _: None)

        monkeypatch.setattr(client, "_query", query)
        monkeypatch.setattr(client, "_open_query_stream", stream)

    def commands(self):
        return [command for command, _ in self.calls]


def run(client, mode):
    if mode == "query":
        return client.query(QUERY)
    with client.query_stream(QUERY) as response:
        return response.json, []


@pytest.fixture(params=[Connector, ConnectorRest], ids=["TCP", "REST"])
def make(request, monkeypatch):
    negotiated(monkeypatch, HELLO_VERSION)
    clients = []

    def make(**options):
        options.setdefault("use_ssl", False)
        client = request.param(**options)
        clients.append(client)
        return client

    yield make
    for client in clients:
        client.close()


@pytest.mark.parametrize("mode", ["query", "stream"])
def test_password_login_requests_lifetime_and_sends_signed_token(
        make, monkeypatch, mode):
    client = make(user="alice", password="secret", token_lifetime=3600)
    server = FakeServer(monkeypatch, client)
    assert run(client, mode) == (SUCCESS, [])
    assert server.logins == [
        {"username": "alice", "password": "secret", "token_lifetime": 3600}]
    assert server.calls == [("Authenticate", None), ("FindEntity", "adbs_1")]
    session = client.shared_data.session
    assert session.signed and session.session_token_ttl == 3600


def test_token_without_lifetime_is_never_renewed_by_age(make, monkeypatch):
    client = make(user="alice", password="secret")
    server = FakeServer(monkeypatch, client)
    client.query(QUERY)
    assert server.logins == [{"username": "alice", "password": "secret"}]
    # A token without a lifetime never expires, so age alone never renews it.
    client.shared_data.session.session_started -= 10 ** 9
    client.query(QUERY)
    assert server.commands() == ["Authenticate", "FindEntity", "FindEntity"]


@pytest.mark.parametrize("mode", ["query", "stream"])
def test_token_is_replaced_before_it_expires(make, monkeypatch, mode):
    client = make(user="alice", password="secret", token_lifetime=60)
    server = FakeServer(monkeypatch, client)
    run(client, mode)
    # 11 s left: outside the 10 s margin.
    client.shared_data.session.session_started -= 49
    run(client, mode)
    # 9 s left: log in again before sending the query.
    client.shared_data.session.session_started -= 2
    run(client, mode)
    assert server.calls == [
        ("Authenticate", None), ("FindEntity", "adbs_1"),
        ("FindEntity", "adbs_1"),
        ("Authenticate", None), ("FindEntity", "adbs_2")]
    assert server.logins[1] == server.logins[0]


@pytest.mark.parametrize("mode", ["query", "stream"])
@pytest.mark.parametrize("rejection", [EXPIRED, REJECTED],
                         ids=["expired", "unauthenticated"])
def test_rejected_token_logs_in_again_and_retries_once(
        make, monkeypatch, mode, rejection):
    client = make(user="alice", password="secret")
    server = FakeServer(monkeypatch, client, replies=[rejection])
    assert run(client, mode) == (SUCCESS, [])
    assert server.calls == [
        ("Authenticate", None), ("FindEntity", "adbs_1"),
        ("Authenticate", None), ("FindEntity", "adbs_2")]


def test_second_rejection_is_returned_without_another_retry(make, monkeypatch):
    client = make(user="alice", password="secret")
    server = FakeServer(monkeypatch, client, replies=[EXPIRED, EXPIRED])
    assert client.query(QUERY) == (EXPIRED, [])
    assert server.commands() == [
        "Authenticate", "FindEntity", "Authenticate", "FindEntity"]


def test_failed_login_after_expiry_clears_the_token(make, monkeypatch):
    client = make(user="alice", password="secret")
    server = FakeServer(monkeypatch, client, replies=[EXPIRED])
    original = server.answer

    def answer(c, q):
        if "Authenticate" in q[0] and server.logins:
            server.calls.append(("Authenticate", None))
            return [{"Authenticate": {"status": -1, "info": "Password changed"}}]
        return original(c, q)

    server.answer = answer
    with pytest.raises(Exception, match="Password changed"):
        client.query(QUERY)
    assert server.commands() == ["Authenticate", "FindEntity", "Authenticate"]
    assert client.shared_data.session is None


@pytest.mark.parametrize("mode", ["query", "stream"])
@pytest.mark.parametrize("rejection, message", [
    (EXPIRED, "configured token has expired"),
    (REJECTED, "rejected the configured token: Bad signature"),
], ids=["expired", "unauthenticated"])
def test_configured_token_is_sent_directly_and_never_renewed(
        make, monkeypatch, mode, rejection, message):
    client = make(token="adbs_configured")
    server = FakeServer(monkeypatch, client, replies=[SUCCESS, rejection])
    assert run(client, mode) == (SUCCESS, [])
    with pytest.raises(UnauthenticatedException, match=message):
        run(client, mode)
    assert server.calls == [("FindEntity", "adbs_configured")] * 2


@pytest.mark.parametrize("mode", ["query", "stream"])
def test_personal_token_is_exchanged_and_can_renew(make, monkeypatch, mode):
    client = make(user="alice", token="adbp_personal", token_lifetime=60)
    server = FakeServer(monkeypatch, client, replies=[EXPIRED])
    assert run(client, mode) == (SUCCESS, [])
    assert server.logins == [
        {"username": "alice", "token": "adbp_personal", "token_lifetime": 60}] * 2
    assert server.calls == [
        ("Authenticate", None), ("FindEntity", "adbs_1"),
        ("Authenticate", None), ("FindEntity", "adbs_2")]
    assert client.shared_data.session.session_token_ttl == 60


def test_earlier_v2_session_response_can_refresh(make, monkeypatch):
    client = make(token="adbp_personal")
    calls = []

    def answer(q, blobs=None, try_resume=True):
        command = next(iter(q[0]))
        calls.append(command)
        if command == "FindEntity":
            return (REJECTED if len(calls) == 2 else SUCCESS), []
        if command == "Authenticate":
            assert q[0][command] == {"token": "adbp_personal"}
        else:
            assert q[0][command] == {"refresh_token": "refresh"}
        return [{command: {"status": 0, "session_token": "session",
                           "refresh_token": "refresh", "session_token_expires_in": 60,
                           "refresh_token_expires_in": 600}}], []

    monkeypatch.setattr(client, "_query", answer)
    assert client.query(QUERY) == (SUCCESS, [])
    assert calls == ["Authenticate", "FindEntity",
                     "RefreshToken", "FindEntity"]


def test_configured_token_rejects_token_lifetime(make, monkeypatch):
    client = make(token="adbs_configured", token_lifetime=3600)
    server = FakeServer(monkeypatch, client)
    with pytest.raises(ValueError, match="configured signed token keeps the lifetime"):
        client.query(QUERY)
    assert server.calls == []


def test_server_0_20_rejects_token_lifetime(make, monkeypatch):
    negotiated(monkeypatch, LEGACY_HELLO_VERSION)
    client = make(user="alice", password="secret", token_lifetime=3600)
    server = FakeServer(monkeypatch, client)
    with pytest.raises(ValueError, match="requires ApertureDB 1.0.0"):
        client.query(QUERY)
    assert server.calls == []


@pytest.mark.parametrize("lifetime", [True, 0, 10, -5, 3600.0, "3600"])
def test_invalid_token_lifetime_is_rejected_before_login(
        make, monkeypatch, lifetime):
    client = make(user="alice", password="secret", token_lifetime=lifetime)
    server = FakeServer(monkeypatch, client)
    with pytest.raises(ValueError, match="whole number of seconds"):
        client.query(QUERY)
    assert server.calls == []


def test_login_without_a_token_in_the_reply_fails(make, monkeypatch):
    client = make(user="alice", password="secret")

    def query(q, blobs=None, try_resume=True):
        return [{"Authenticate": {"status": 0}}], []

    monkeypatch.setattr(client, "_query", query)
    with pytest.raises(Exception, match="Unexpected response"):
        client.query(QUERY)
    assert client.shared_data.session is None


def test_clones_share_one_renewal(make, monkeypatch):
    client = make(user="alice", password="secret", token_lifetime=60)
    clones = [client.clone() for _ in range(3)]
    try:
        assert all(c.config.token_lifetime == 60 for c in clones)
        server = FakeServer(monkeypatch, client, *clones)
        client.query(QUERY)
        client.shared_data.session.session_started -= 55
        barrier = Barrier(len(clones))

        def query(c):
            barrier.wait(timeout=5)
            return c.query(QUERY)

        with ThreadPoolExecutor(max_workers=len(clones)) as pool:
            assert list(pool.map(query, clones)) == [(SUCCESS, [])] * 3
        assert server.commands().count("Authenticate") == 2
        assert server.calls[2] == ("Authenticate", None)
        assert server.calls[3:] == [("FindEntity", "adbs_2")] * 3
    finally:
        for c in clones:
            c.close()


def test_token_lifetime_overrides_keys_and_configs(make):
    configuration = Configuration("localhost", 55555, "alice", "secret", "c",
                                  use_ssl=False, token_lifetime=120)
    assert make(config=configuration).config.token_lifetime == 120
    assert make(config=configuration,
                token_lifetime=600).config.token_lifetime == 600
    assert configuration.token_lifetime == 120
    key = configuration.deflate()
    assert make(key=key).config.token_lifetime is None
    assert make(key=key, token_lifetime=600).config.token_lifetime == 600

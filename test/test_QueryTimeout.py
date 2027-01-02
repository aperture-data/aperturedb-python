"""Query deadlines and disconnect errors, tested against local sockets."""

import json
import math
import socket
import ssl
import struct
import subprocess
import threading
import time
from http.client import parse_headers
from types import SimpleNamespace

import pytest

from aperturedb import _query_wire
from aperturedb._query_wire import ProtocolError
from aperturedb.Configuration import Configuration
from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.QueryError import QueryTimeoutError

QUERY = [{"GetStatus": {}}]
RESULT = [{"GetStatus": {"status": 0}}]
LIMIT = 0.5


def blob_records(blobs):
    return b"".join(struct.pack("!q", len(b)) + b + struct.pack("!Q", len(b))
                    for b in blobs)


def native_reply(blobs=(), result=RESULT):
    header = json.dumps(
        {"version": 4, "status": 200, "outcome": "completed"}).encode()
    array = json.dumps(result).encode()
    prefix = struct.pack("!III", len(header), len(array), len(blobs))
    return prefix + header + array + blob_records(blobs)


def http_reply(blobs=()):
    array = json.dumps(RESULT).encode()
    body = array + blob_records(blobs)
    return (b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            b"ApertureDB-Version: 4\r\nApertureDB-Outcome: completed\r\n"
            + f"ApertureDB-Blob-Count: {len(blobs)}\r\n".encode()
            + f"ApertureDB-Array-Size: {len(array)}\r\n".encode()
            + f"Content-Length: {len(body)}\r\n\r\n".encode()
            + body)


@pytest.fixture
def serve():
    """Run one handler per accepted connection, in order."""
    listeners, stop = [], threading.Event()

    def start(*handlers, context=None):
        listener = socket.create_server(("127.0.0.1", 0))
        listeners.append(listener)

        def run():
            for handler in handlers:
                try:
                    peer, _ = listener.accept()
                    if context is not None:
                        peer = context.wrap_socket(peer, server_side=True)
                    with peer:
                        handler(peer, stop)
                except OSError:
                    pass
        threading.Thread(target=run, daemon=True).start()
        return listener.getsockname()[1]
    yield start
    stop.set()
    for listener in listeners:
        listener.close()


def read_request(peer):
    """Read one complete request. Only the upload tests send input blobs."""
    with peer.makefile("rb") as stream:
        prefix = stream.read(12)
        if not prefix:
            return False
        if prefix.startswith(b"POST "):
            stream.readline()  # Rest of the request line.
            size = int(parse_headers(stream)["Content-Length"])
        else:
            header, array, count = struct.unpack("!III", prefix)
            assert count == 0
            size = header + array
        return len(stream.read(size)) == size


def silent(peer, stop):
    # Accept the next connection as soon as the timed-out client disconnects.
    while peer.recv(65536):
        pass


def never_reads(peer, stop):
    stop.wait(10)


def hang_up(peer, stop):
    read_request(peer)


def answer(data):
    def handler(peer, stop):
        while read_request(peer):
            peer.sendall(data)
    return handler


def trickle(data):
    def handler(peer, stop):
        read_request(peer)
        for byte in data:
            peer.sendall(bytes([byte]))
            if stop.wait(0.05):
                return
    return handler


@pytest.fixture
def connect():
    clients = []

    def make(cls, port, **options):
        client = cls(host="127.0.0.1", port=port, **{
            "use_ssl": False, "authenticate": False, **options})
        clients.append(client)
        return client
    yield make
    for client in clients:
        client.close()


def assert_times_out(run, match="No complete response after 0.5 s"):
    started = time.monotonic()
    with pytest.raises(QueryTimeoutError, match=match) as caught:
        run()
    elapsed = time.monotonic() - started
    assert LIMIT * 0.9 <= elapsed < LIMIT + 1
    assert isinstance(caught.value, ConnectionError)
    assert isinstance(caught.value, TimeoutError)
    return elapsed


@pytest.mark.parametrize("cls,reply", [(Connector, native_reply()), (ConnectorRest, http_reply())],
                         ids=["TCP", "REST"])
def test_connector_works_again_after_a_timeout(serve, connect, cls, reply):
    client = connect(cls, serve(silent, answer(reply)), query_timeout=LIMIT)
    assert_times_out(lambda: client.query(QUERY))
    assert not client.connected
    assert client.query(QUERY)[0] == RESULT
    # Idle time between queries does not count.
    time.sleep(LIMIT + 0.1)
    assert client.query(QUERY)[0] == RESULT


@pytest.mark.parametrize("cls", [Connector, ConnectorRest])
def test_per_query_timeout_overrides_the_connector(serve, connect, cls):
    client = connect(cls, serve(silent), query_timeout=30)
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT))


def test_zero_timeout_removes_the_limit(serve, connect):
    def slow(peer, stop):
        read_request(peer)
        time.sleep(0.4)
        peer.sendall(native_reply())
    client = connect(Connector, serve(slow), query_timeout=0.1)
    assert client.query(QUERY, timeout=0)[0] == RESULT
    client = connect(Connector, serve(slow), query_timeout=0)
    assert client.query(QUERY)[0] == RESULT


def test_limit_does_not_carry_over_to_an_unlimited_query(serve, connect):
    def handler(peer, stop):
        read_request(peer)
        peer.sendall(native_reply())
        read_request(peer)
        time.sleep(0.6)
        peer.sendall(native_reply())
    client = connect(Connector, serve(handler))
    client.query(QUERY, timeout=0.3)
    assert client.query(QUERY)[0] == RESULT


def test_slow_response_cannot_extend_the_limit(serve, connect):
    client = connect(Connector, serve(trickle(native_reply())))
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT),
                     match=r"\([1-9]\d* bytes received\)")


@pytest.mark.parametrize("cls,reply", [(Connector, native_reply), (ConnectorRest, http_reply)])
@pytest.mark.parametrize("stream,blobs", [(False, ()), (True, ()), (True, (b"x",))])
def test_json_processing_counts_toward_the_limit(serve, connect, monkeypatch, cls, reply, stream, blobs):
    def send_response(peer, stop):
        read_request(peer)
        peer.sendall(reply(blobs))

    client = connect(cls, serve(send_response, answer(reply())))
    # Advance the wire clock during JSON validation, after receipt of the
    # metadata. This exercises the deadline independently of machine speed.
    now = 0
    validate = _query_wire._validate_array

    def slow_validation(array):
        nonlocal now
        now += LIMIT
        return validate(array)

    monkeypatch.setattr(_query_wire, "time",
                        SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(_query_wire, "_validate_array", slow_validation)
    with pytest.raises(QueryTimeoutError, match=r"\([1-9]\d* bytes received\)"):
        if stream:
            with client.query_stream(QUERY, timeout=LIMIT):
                pytest.fail("Late metadata was exposed to the caller")
        else:
            client.query(QUERY, timeout=LIMIT)
    assert not client.connected
    assert not client.last_query_ok()
    if cls is ConnectorRest:
        assert client.http_session is None
    else:
        assert client.conn is None
    assert client.query(QUERY, timeout=5)[0] == RESULT


@pytest.mark.parametrize("cls,reply", [(Connector, native_reply()), (ConnectorRest, http_reply())],
                         ids=["TCP", "REST"])
@pytest.mark.parametrize("finish", [False, True], ids=["stall", "late-completion"])
def test_partial_response_cannot_restart_the_timeout(serve, connect, cls, reply, finish):
    def handler(peer, stop):
        read_request(peer)
        stop.wait(0.35)
        peer.sendall(reply[:-5])
        if finish:
            stop.wait(0.35)
            peer.sendall(reply[-5:])
        else:
            stop.wait(10)
    client = connect(cls, serve(handler))
    elapsed = assert_times_out(lambda: client.query(QUERY, timeout=LIMIT))
    # The native socket can limit each read to the remaining budget.
    # Requests may stay blocked inside a read until more data arrives.
    if cls is Connector:
        assert elapsed < LIMIT + 0.25
    assert not client.connected


def test_stream_shares_one_deadline(serve, connect):
    def handler(peer, stop):
        read_request(peer)
        peer.sendall(native_reply([b"x" * 100])[:-50])
        stop.wait(10)
    client = connect(Connector, serve(handler))

    def run():
        with client.query_stream(QUERY, timeout=LIMIT) as response:
            next(response.blobs).read()
    assert_times_out(run)
    assert not client.connected


def test_stream_deadline_applies_to_buffered_blob_data(serve, connect):
    client = connect(Connector, serve(answer(native_reply([b"abc"]))))
    with client.query_stream(QUERY, timeout=LIMIT) as response:
        blob = next(response.blobs)
        assert blob.read(1) == b"a"
        time.sleep(LIMIT + 0.1)
        with pytest.raises(QueryTimeoutError):
            blob.read()
    assert not client.connected


def test_completed_blobs_still_return_eof_after_the_deadline(serve, connect):
    client = connect(Connector, serve(answer(native_reply([b"abc", b""]))))
    with client.query_stream(QUERY, timeout=LIMIT) as response:
        blob = next(response.blobs)
        assert blob.read() == b"abc"
        empty = next(response.blobs)
        assert response.complete
        time.sleep(LIMIT + 0.1)
        assert blob.read() == empty.read() == b""
    assert client.connected


@pytest.mark.parametrize("cls", [Connector, ConnectorRest])
def test_upload_to_a_server_that_does_not_read(serve, connect, cls):
    client = connect(cls, serve(never_reads))
    assert_times_out(lambda: client.query(
        QUERY, [b"x" * (64 << 20)], timeout=LIMIT))


def test_tls_upload_and_wait(serve, connect, tmp_path):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                    "-subj", "/CN=localhost", "-keyout", tmp_path / "key", "-out", tmp_path / "crt"],
                   check=True, capture_output=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "crt", tmp_path / "key")

    def slow_reader(peer, stop):
        while peer.recv(16384) and not stop.wait(0.05):
            pass
    for handler, blobs in ((silent, []), (slow_reader, [b"x" * (64 << 20)])):
        client = connect(Connector, serve(handler, context=context),
                         use_ssl=True, verify_hostname=False)
        assert_times_out(lambda: client.query(QUERY, blobs, timeout=LIMIT))


def test_unanswered_tls_handshake_is_reported_as_not_sent(serve, connect):
    client = connect(Connector, serve(never_reads),
                     use_ssl=True, verify_hostname=False)
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT),
                     match="before it was sent")


def test_connection_retries_stay_within_the_limit(connect):
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port = listener.getsockname()[1]
    client = connect(Connector, port, retry_max_attempts=0)
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT),
                     match="before it was sent")


def test_login_counts_toward_the_limit(serve, connect):
    client = connect(Connector, serve(silent), authenticate=True,
                     user="admin", password="secret")
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT),
                     match="the query was not sent")
    assert not client.shared_data.lock.locked()


def test_successful_login_does_not_restart_the_timeout(serve, connect):
    def handler(peer, stop):
        read_request(peer)
        stop.wait(0.35)
        peer.sendall(native_reply(result=[
            {"Authenticate": {"status": 0, "token": "adbs_token"}}]))
        read_request(peer)
        stop.wait(0.35)
        peer.sendall(native_reply())
    client = connect(Connector, serve(handler), authenticate=True,
                     user="admin", password="secret")
    assert_times_out(lambda: client.query(QUERY, timeout=LIMIT))
    assert client.authenticated
    assert not client.connected


def test_waiting_for_another_login_counts_toward_the_limit(connect):
    client = connect(Connector, 1, authenticate=True, token="adbs_token")
    with client.shared_data.lock:
        assert_times_out(lambda: client.query(QUERY, timeout=LIMIT),
                         match="before it was sent")


def test_disconnect_reports_bytes_and_time(serve, connect):
    client = connect(Connector, serve(hang_up))
    with pytest.raises(ProtocolError, match=(
            r"Connection closed before the full response arrived "
            r"\(0 bytes received after 0\.\d s\)")):
        client.query(QUERY, timeout=5)


def test_partial_response_counts_only_the_current_query(serve, connect):
    def handler(peer, stop):
        read_request(peer)
        peer.sendall(native_reply())
        read_request(peer)
        peer.sendall(native_reply()[:7])
    client = connect(Connector, serve(handler))
    client.query(QUERY)
    with pytest.raises(ProtocolError, match=r"\(7 bytes received"):
        client.query(QUERY)


@pytest.mark.parametrize("value", [-1, math.nan, math.inf, 1e30, "60", True, False])
def test_invalid_timeouts_are_rejected(connect, value):
    client = connect(Connector, 1)
    with pytest.raises(ValueError, match="positive number of seconds"):
        client.query(QUERY, timeout=value)


@pytest.mark.parametrize("cls", [Connector, ConnectorRest])
def test_clones_and_configurations_keep_the_timeout(connect, cls):
    client = connect(cls, 1, query_timeout=60)
    clone = client.clone()
    assert clone.config.query_timeout == 60
    config = Configuration("localhost", 1, "", "", "x",
                           use_ssl=False, query_timeout=5)
    assert cls(config=config).config.query_timeout == 5
    assert cls(config=config, query_timeout=7).config.query_timeout == 7

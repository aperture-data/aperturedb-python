#
# The MIT License
#
# @copyright Copyright (c) 2017 Intel Corporation
# @copyright Copyright (c) 2021 ApertureData Inc
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"),
# to deal in the Software without restriction,
# including without limitation the rights to use, copy, modify,
# merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
# ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
# THE SOFTWARE.
#
from __future__ import annotations
from typing import Optional, Any, Iterator
import sys
import os
import socket
import time
import json
import ssl
import logging
from datetime import datetime

import keepalive

from threading import Lock
from types import SimpleNamespace
from dataclasses import dataclass, field, replace
from contextlib import contextmanager

from aperturedb._query_wire import (
    BufferedInput, Deadline, ProtocolError, QueryResponse, PROTOCOL_VERSION, PREFIX, MAX_HEADER,
    RequestBody, native_response)
from aperturedb.Configuration import Configuration, PERSONAL_TOKEN_PREFIX
from aperturedb.LoggingUtils import censor_tokens
from aperturedb.types import InputBlobs, OutputBlobs, QueryResults
from aperturedb.QueryError import (
    IncompleteBlobError, QueryError, QueryInput, QueryTimeoutError, command_result, is_error_status)

logger = logging.getLogger(__name__)


# aperturedb's param ADB_MAX_CONNECTION_MESSAGE_SIZE_MB = 2048 by default
DEFAULT_MAX_MESSAGE_SIZE_MB = 2048

# Query retry constants
DEFAULT_RETRY_INTERVAL_SECONDS = 1
DEFAULT_RETRY_MAX_ATTEMPTS = 3
DEFAULT_SESSION_EXPIRY_OFFSET_SEC = 10

# Status codes
STATUS_OK = 0
STATUS_ERROR_DEFAULT = -2

# Transaction-level rejection codes. Both guarantee that no command ran.
CODE_UNAUTHENTICATED = "unauthenticated"
CODE_TOKEN_EXPIRED = "token_expired"


def _session_expiry_offset() -> int:
    return int(os.getenv("SESSION_EXPIRY_OFFSET_SEC",
                         DEFAULT_SESSION_EXPIRY_OFFSET_SEC))


@dataclass
class Session():
    """
    The signed token shared by a connector and its clones.

    Its lifetime (``session_token_ttl``) is the ``token_lifetime`` the client
    asked for. Without one the token never expires, and the lifetime is None.
    """

    session_token:      str
    session_token_ttl:  Optional[int] = None
    session_started:    float = field(default_factory=time.time)

    def valid(self) -> bool:
        if self.session_token_ttl is None:
            # The token never expires: renew only if the server rejects it.
            return True

        session_age = time.time() - self.session_started

        # This triggers renewal if the session is about to expire.
        if session_age > self.session_token_ttl - _session_expiry_offset():
            return False

        return True


class Connector(object):
    """
    **Class to facilitate connections with an instance of ApertureDB**

    It lets the client execute any JSON query based on the [ApertureDB query language specification](/query-reference/requests/request-format)
    It manages the TCP connection to the database.

    !!! note
        - The connection is established only when a query is run.
        - A new connection is established for each instance that runs a query, and gets closed explicitly by calling `close()` or at destruction.

    Args:
        host (str): Address of the host to connect to.
        port (int): Defaults to 55555 for TLS. Required for plaintext TCP.
        user (str): Username to specify while establishing a connection.
        password (str): Password to specify while connecting to ApertureDB.
        token (str): Token to use while connecting to the database.
        use_ssl (bool): Use SSL to encrypt communication with the database.
        use_keepalive (bool): Set keepalive on the connection with the database.
            This has two benefits: It reduces the chance of disconnection for a long-running query,
            and it means that disconnections are detected sooner.
            Turn this off to reduce traffic on high-cost network connections.
        config (Configuration): Configuration object to use for connection.
        key (str): Aperture Key, configuration as a deflated compressed string
        token_lifetime (int): Seconds each token from a password or personal-token login stays
            valid. When unset, tokens never expire. The SDK logs in again
            shortly before the token expires, or when the server rejects it.
        query_timeout (float): Seconds each query may take, including connecting and
            logging in. A query that takes longer raises `QueryTimeoutError`.
            DNS lookups, blocking HTTP operations and JSON processing can delay
            the exception.
            When unset or 0, queries have no time limit.

    The Configuration class options:
    host,port,user,password,token,use_ssl,use_keepalive,retry_interval_seconds,retrun_max_attempts
    are all ignored in the initializer if a config or key is passed in.
    token_lifetime and query_timeout, when given, override the value of a config or key.

    If a key is passed in, it is chosen over a config.

    shared_data and authenticate are not Configuration class based options, and
    have no overrides.

    """

    def __init__(self, host="localhost", port=None,
                 user="", password="", token="",
                 use_ssl=True,
                 ca_cert=None,
                 shared_data=None,
                 authenticate=True,
                 use_keepalive=True,
                 verify_hostname=True,
                 retry_interval_seconds=DEFAULT_RETRY_INTERVAL_SECONDS,
                 retry_max_attempts=DEFAULT_RETRY_MAX_ATTEMPTS,
                 config: Optional[Configuration] = None,
                 key: Optional[str] = None,
                 connect: bool = False,
                 token_lifetime: Optional[int] = None,
                 query_timeout: Optional[float] = None):
        """
        Constructor for the Connector class.
        """
        self.connected = False
        self.response, self.blobs = None, []
        self.response_header = None
        self.last_query_time = 0
        self.authenticated = False
        self.last_query_timestamp = None
        if key is not None or config is not None:
            if key is not None:
                self.config = Configuration.reinflate(key)
            else:
                self.config = config
        else:
            # Create a configuration object, to show better error messages
            self.config = Configuration(
                host=host,
                port=port,
                use_ssl=use_ssl,
                ca_cert=ca_cert,
                verify_hostname=verify_hostname,
                username=user,
                password=password,
                name="runtime",
                token=token,
                use_keepalive=use_keepalive,
                retry_interval_seconds=retry_interval_seconds,
                retry_max_attempts=retry_max_attempts
            )
        if token_lifetime is not None:
            # Keys never store a lifetime, so it can be set alongside one.
            self.config = replace(self.config, token_lifetime=token_lifetime)
        if query_timeout is not None:
            self.config = replace(self.config, query_timeout=query_timeout)

        self.host = self.config.host
        self.port = self.config.port
        self.use_ssl = self.config.use_ssl
        self.use_keepalive = self.config.use_keepalive
        self.token = self.config.token
        self.conn = None
        self._wire_input = None
        self._query_lock = Lock()
        self._active_response = None
        self._deadline = None

        if shared_data is None:
            self.shared_data = SimpleNamespace()
            self.shared_data.session = None
            self.shared_data.lock = Lock()
        else:
            self.shared_data = shared_data

        self.should_authenticate = authenticate
        if connect:
            self.connect()

    def authenticate(self, shared_data, user, password, token):
        """
        Authenticate if this connector and its clones have no shared session.
        Called automatically by query().
        """
        self.shared_data = shared_data
        with self._session_lock():
            if shared_data.session is None:
                self._authenticate(user, password, token)
            self.authenticated = True
            return shared_data.session

    def _session_lock(self):
        lock = self.shared_data.lock
        return lock if self._deadline is None else self._timed_session_lock(lock)

    @contextmanager
    def _timed_session_lock(self, lock):
        # Another clone may hold the lock while it logs in.
        if not lock.acquire(timeout=self._deadline.remaining()):
            raise self._deadline.error()
        try:
            yield
        finally:
            lock.release()

    @contextmanager
    def _query_context(self, query, timeout):
        """Own the connector through login, submission and any session renewal."""
        if not self._query_lock.acquire(blocking=False):
            raise RuntimeError("A query is already running on this connector")
        try:
            if self._active_response is not None:
                raise RuntimeError(
                    "Finish or close the active query stream before another query")
            self._deadline = Deadline.from_timeout(
                self.config.query_timeout if timeout is None else timeout)
            yield self._prepare_query(query)
        except QueryTimeoutError:
            self._close_transport()
            raise
        finally:
            self._deadline = None
            self._query_lock.release()

    def _close_transport(self):
        connection, self.conn = getattr(self, 'conn', None), None
        if connection is not None:
            try:
                connection.close()
            except OSError:
                pass
        self.connected = False
        self._wire_input = None

    def close(self):
        response = getattr(self, '_active_response', None)
        if response is not None and not response.closed:
            response.abort()
        self._close_transport()

    def __del__(self):
        self.close()

    @staticmethod
    def _message_limit():
        limit = int(os.getenv("MAX_MESSAGE_SIZE_MB",
                    DEFAULT_MAX_MESSAGE_SIZE_MB))
        if limit <= 0:
            raise ValueError("MAX_MESSAGE_SIZE_MB must be positive")
        return limit << 20

    def _token_lifetime(self) -> Optional[int]:
        lifetime = getattr(self.config, "token_lifetime", None)
        if lifetime is None:
            return None
        margin = _session_expiry_offset()
        if type(lifetime) is not int or lifetime <= margin:
            raise ValueError(
                "token_lifetime must be a whole number of seconds greater "
                f"than the {margin} s renewal margin")
        return lifetime

    def _authenticate(self, user, password="", token=""):
        if not password and not token:
            raise Exception(
                "Either password or token must be specified for authentication")
        lifetime = self._token_lifetime()
        if not password and not token.startswith(PERSONAL_TOKEN_PREFIX):
            if lifetime is not None:
                raise ValueError(
                    "A configured signed token keeps the lifetime it was created with")
            # Authenticate does not accept signed tokens: send it with queries.
            self.shared_data.session = Session(token)
            return

        arguments = {"password": password} if password else {"token": token}
        if user:
            arguments["username"] = user
        if lifetime is not None:
            arguments["token_lifetime"] = lifetime

        # The server starts the lifetime when it receives the login, so
        # timing from the request keeps the local estimate on the early side.
        started = time.time()
        # Authentication runs under the shared session lock. A transport
        # reconnect must not try to renew the session and acquire it again.
        try:
            response, output = self._query([{"Authenticate": arguments}])
        except QueryTimeoutError as error:
            raise QueryTimeoutError(
                "Login timed out before completion and the query was not sent") from error
        if self._deadline is not None:
            self._deadline.sent = False
        # Attribute login failures without retaining credentials in exceptions.
        login = QueryInput(None, [{"Authenticate": {}}], [])
        if output:
            raise ProtocolError(
                "Unexpected response blobs during authentication")
        if not isinstance(response, list) or len(response) > 1:
            raise ProtocolError("Unexpected response to Authenticate")
        if not response and response.header["status"] != 200:
            raise QueryError.from_header(response.header, item=login)
        if not response:
            raise ProtocolError("Unexpected response to Authenticate")
        try:
            name, session_info = command_result(response[0], 0)
        except ValueError as exc:
            raise ProtocolError("Unexpected response to Authenticate") from exc
        if name == "Authenticate" and response.header["status"] != 200:
            raise QueryError.request_error(response, login, [login])
        if name != "Authenticate" or session_info is None:
            raise ProtocolError("Unexpected response to Authenticate")
        if is_error_status(session_info["status"]):
            raise QueryError(session_info, command_index=0, item=login,
                             input_command_index=0).with_header(response.header)
        if session_info["status"] != STATUS_OK:
            raise ProtocolError("Unexpected status from Authenticate")
        signed_token = session_info.get("token")
        if not isinstance(signed_token, str) or not signed_token:
            raise ProtocolError(
                "Unexpected response to Authenticate without a session token")
        self.shared_data.session = Session(signed_token, lifetime, started)

    @staticmethod
    def _is_session_rejected(response):
        header = response.header
        return (header["status"] == 401 and header["outcome"] == "rejected"
                and header["code"] in (CODE_UNAUTHENTICATED, CODE_TOKEN_EXPIRED)
                and not response)

    @staticmethod
    def _is_authentication_query(query):
        # A rejected explicit login is a credential failure. Authenticate does
        # not use the request's current session for authorization.
        if isinstance(query, str):
            try:
                query = json.loads(query)
            except (TypeError, ValueError):
                return False
        return isinstance(query, (list, tuple)) and len(query) == 1 and \
            isinstance(query[0], dict) and \
            "Authenticate" in query[0]

    def _renew_session(self, rejected_session=None, rejection=None):
        if rejection is not None and self._deadline is not None:
            # The server confirmed that no commands ran.
            self._deadline.sent = False
        with self._session_lock():
            session = self.shared_data.session
            if session is not None and (session is rejected_session or
                                        not session.valid()):
                # Another connector may have renewed this shared session while
                # we waited for the lock or for a rejected query's response.
                # A configured signed token cannot be exchanged at login.
                # Preserve the server's rejection for the caller.
                if rejection is not None and not self.config.password and not (
                        self.token or "").startswith(PERSONAL_TOKEN_PREFIX):
                    raise QueryError.from_header(rejection.header)
                self._login_again()

    def _login_again(self):
        # The caller already holds the shared lock.
        self.authenticated = False
        self.shared_data.session = None
        self._authenticate(self.config.username,
                           self.config.password, self.token)
        self.authenticated = True

    def _build_ssl_context(self):
        """
        Builds an SSL context for the connection.
        There are 3 scenarios:
        1. verify_hostname is False, we don't verify the hostname
        2. verify_hostname is True and ca_cert is provided, we verify the hostname using the provided ca_cert
        3. verify_hostname is True and ca_cert is not provided, we verify the hostname using the system's default CA certificates
        """
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        if not self.config.verify_hostname:
            self.context.check_hostname = False
            self.context.verify_mode = ssl.CERT_NONE
        elif self.config.ca_cert:
            self.context.load_verify_locations(
                cafile=self.config.ca_cert
            )
        else:
            self.context.load_default_certs(ssl.Purpose.SERVER_AUTH)
        return self.context

    def _connect(self):
        connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.conn = connection
        try:
            connection.setsockopt(socket.SOL_TCP, socket.TCP_NODELAY, 1)
            if self.use_keepalive:
                keepalive.set(connection)
            if sys.platform.startswith('linux'):
                connection.setsockopt(
                    socket.SOL_TCP, socket.TCP_QUICKACK, 1)
            deadline = self._deadline
            connection.settimeout(
                10 if deadline is None else min(10, deadline.remaining()))
            connection.connect((self.host, self.port))
            if self.use_ssl:
                context = self._build_ssl_context()
                if deadline is not None:
                    connection.settimeout(min(10, deadline.remaining()))
                connection = context.wrap_socket(
                    connection,
                    server_hostname=self.host if self.config.verify_hostname else None)
                self.conn = connection
            connection.settimeout(None)
            self._wire_input = BufferedInput(
                connection.recv, set_timeout=connection.settimeout)
            self.connected = True
        except BaseException:
            self._close_transport()
            raise

    def _ensure_connection(self, details=None):
        if self.connected:
            return
        attempts = 0
        maximum = self.config.retry_max_attempts
        if not isinstance(maximum, int) or maximum < 0:
            raise ValueError(
                "retry_max_attempts must be a nonnegative integer")
        while not maximum or attempts < maximum:
            attempts += 1
            try:
                self._connect()
                return
            except (ProtocolError, QueryTimeoutError, ssl.SSLCertVerificationError, FileNotFoundError):
                raise
            except OSError as error:
                self._close_transport()
                deadline = self._deadline
                if deadline is not None and deadline.expired():
                    raise deadline.error() from error
                if maximum and attempts >= maximum:
                    raise ConnectionError(
                        f"Could not connect to ApertureDB {self.config}; "
                        f"self.connected=False, attempts={attempts}: {error}") from error
                logger.warning("Connection attempt failed for %s%s", self.config,
                               f" ({details})" if details else "")
                pause = self.config.retry_interval_seconds
                if deadline is not None:
                    pause = min(pause, deadline.remaining())
                time.sleep(pause)

    def connect(self, details: str = None):
        if getattr(self, '_active_response', None) is not None:
            raise RuntimeError(
                "Finish or close the active query stream before reconnecting")
        self._close_transport()
        self._ensure_connection(details)

    def _send(self, data, deadline):
        if deadline is None:
            self.conn.sendall(data)
            return
        # TLS sendall() restarts the socket timeout for every record.
        view = memoryview(data)
        while view:
            self.conn.settimeout(deadline.remaining())
            deadline.sent = True
            sent = self.conn.send(view)
            if not sent:
                raise ConnectionError("Connection closed during upload")
            view = view[sent:]

    def _start_query_response(self, query_str, blobs, release):
        session = self.shared_data.session
        token = "" if session is None else session.session_token
        limit = self._message_limit()
        metadata = {"version": PROTOCOL_VERSION}
        if token:
            metadata["token"] = token
        header = json.dumps(metadata, separators=(",", ":")).encode("utf-8")
        if len(header) > MAX_HEADER:
            raise ValueError("Query header exceeds its size limit")
        body = RequestBody(query_str, blobs, limit - PREFIX.size - len(header))
        prefix = PREFIX.pack(len(header), len(body.array), len(body.records))
        deadline = self._deadline
        if deadline is None and self._wire_input.deadline is not None:
            self.conn.settimeout(None)
        self._wire_input.begin(deadline)
        self._send(prefix + header + body.array, deadline)
        if body.records:
            for piece in body.native_blob_chunks():
                self._send(piece, deadline)
        return native_response(self._wire_input, limit, release)

    def _open_query_stream(self, query, blob_array=None) -> QueryResponse:
        if self._active_response is not None:
            raise RuntimeError(
                "Finish or close the active query stream before another query")
        deadline = self._deadline

        def release(success):
            try:
                if not success:
                    self._close_transport()
            finally:
                self._active_response = None

        try:
            self.response_header = None
            self._ensure_connection("Initial connection from query")
            query_str = query if isinstance(
                query, str) else json.dumps(query, default=str)
            try:
                response = self._start_query_response(
                    query_str, blob_array, release)
            except QueryTimeoutError:
                raise
            except OSError as error:
                if deadline is not None and (
                        isinstance(error, TimeoutError) or deadline.expired()):
                    raise deadline.error() from error
                if isinstance(error, ConnectionError):
                    raise
                raise ConnectionError(
                    "Query transport failed; the request was not replayed") from error
            self.response_header = response.header
            self._active_response = None if response.closed else response
            return response
        except BaseException:
            release(False)
            raise

    def _prepare_query(self, query):
        self.response, self.blobs = None, []
        self.response_header = None
        if not self.should_authenticate or self._is_authentication_query(query):
            return None
        self._renew_session()
        return self.authenticate(shared_data=self.shared_data, user=self.config.username,
                                 password=self.config.password, token=self.token)

    def _query(self, query, blob_array=None):
        # Session rejection can be retried by query(); uncertain transport
        # failures cannot. Even sendall() may have delivered a committed write.
        with self._open_query_stream(query, blob_array) as response:
            output = []
            for blob in response.blobs:
                if isinstance(blob, dict):
                    output.append(blob)
                    continue
                try:
                    output.append(blob.read())
                except IncompleteBlobError as error:
                    output.append(error.response)
            return response.json, output

    @contextmanager
    def query_stream(self, q, blobs: Optional[InputBlobs] = None, *,
                     timeout: Optional[float] = None) -> Iterator[QueryResponse]:
        """Execute a query with JSON metadata and lazy ordered output blobs.

        Args:
            q (list | str): Command array or its JSON representation.
            blobs (InputBlobs, optional): Sequence of bytes, bytearray or
                memoryview objects, one per input. Protocol v4 also accepts
                UploadError and PartialUpload from aperturedb.types.
            timeout (float, optional): Seconds until the whole response must be
                received, including the time spent processing it inside the
                ``with`` block. Defaults to the connector's ``query_timeout``;
                0 removes the limit.

        Yields:
            QueryResponse: Metadata and ordered ``ResponseBlob`` objects or error dicts.

        Example:
            ```python
            from aperturedb.QueryError import IncompleteBlobError

            with db.query_stream(query) as result:
                print(result.json)
                for blob in result.blobs:
                    if isinstance(blob, dict):
                        print(blob["info"])
                        continue
                    try:
                        data = blob.read()
                    except IncompleteBlobError as error:
                        print(error.response)
                        continue
                    output.write(data)
            ```

        A blob error is a dict with ``status`` -1 and an ``info`` message.
        Its slot is already consumed. Chunks are provisional until the final
        read checks ``blob.successful_bytes``. On a partial blob, ``read()``
        and ``iter_chunks()`` raise ``IncompleteBlobError``. Discard any chunks
        for that blob and continue to the next. Read each binary blob before
        advancing. Exiting with unread bytes closes the connection. An
        interrupted transfer raises ``ConnectionError``. Exhaust ``result.blobs``
        to check the response terminator even when no blobs are expected.
        Another query is rejected while a stream remains active. Clone the
        connector for concurrent work.

        Queries are never replayed after uncertain transport failures.
        """
        with self._query_context(q, timeout) as query_session:
            started = time.time()
            response = self._open_query_stream(q, blobs)
            if query_session is not None and self._is_session_rejected(response.json):
                # An authorization rejection guarantees no commands ran. It
                # must have no blobs and be complete before retrying safely.
                if not response.complete:
                    try:
                        next(response.blobs)
                    except StopIteration:
                        pass
                    else:
                        self.close()
                        raise ProtocolError(
                            "Session rejection included unexpected output blobs")
                self._renew_session(rejected_session=query_session,
                                    rejection=response.json)
                started = time.time()
                response = self._open_query_stream(q, blobs)
        # The open response owns its deadline until consumed or closed.
        try:
            yield response
        finally:
            response.close()
            # A fully consumed stream can be followed by another query
            # before its context exits. Preserve the more recent response.
            if response.complete and self.response_header is response.json.header:
                self.response = response.json
                self.last_query_time = time.time() - started
                self.last_query_timestamp = datetime.now()

    def query(self, q, blobs: Optional[InputBlobs] = None, *,
              timeout: Optional[float] = None) -> tuple[QueryResults, OutputBlobs]:
        """
        Execute a query, authenticating or renewing the shared session as needed.

        If the server rejects the token before executing the query, log in again
        with the configured password or personal token and retry the query once. The SDK also
        logs in again shortly before ``token_lifetime`` runs out. A configured
        signed token cannot be renewed, so its rejection raises
        ``QueryError`` with the rejection code. Permission errors and failures of explicit
        Authenticate queries are returned without this automatic retry.

        Args:
            q (json): native query to be sent
            blobs (InputBlobs, optional): Sequence of bytes, bytearray or
                memoryview objects, one per input. Protocol v4 also accepts
                UploadError and PartialUpload from aperturedb.types.
            timeout (float, optional): Seconds the whole query may take. Defaults
                to the connector's ``query_timeout``; 0 removes the limit.

        Raises:
            ConnectionError: Fatal error, connection to server lost
            QueryTimeoutError: The time limit passed. The connection is closed and
                the query is not replayed. If it was already sent, any changes it
                makes may have been saved. This is also a ``ConnectionError`` and
                a ``TimeoutError``.

        Returns:
            A pair of ordered results and output blobs. Each blob is bytes or,
            if delivery failed, a dict with ``status`` -1 and an ``info`` message.
            Partial deliveries also include ``size`` and ``successful_bytes``.
            Later blobs retain their original positions. Read query metadata on
            results.header or self.response_header. A successful command
            inside a rolled-back transaction does not imply a saved change.
        """
        with self._query_context(q, timeout) as query_session:
            try:
                start = time.time()
                self.response, self.blobs = self._query(q, blobs)
                if query_session is not None and \
                        self._is_session_rejected(self.response):
                    if self.blobs:
                        self.close()
                        raise ProtocolError(
                            "Session rejection included unexpected output blobs")
                    logger.warning(
                        "Session rejected by server. Renewing and retrying query.")
                    self._renew_session(rejected_session=query_session,
                                        rejection=self.response)
                    start = time.time()
                    self.response, self.blobs = self._query(q, blobs)
                self.last_query_time = time.time() - start
                self.last_query_timestamp = datetime.now()
                return self.response, self.blobs
            except BaseException:
                logger.critical("Failed to query",
                                exc_info=True, stack_info=True)
                raise

    def clone(self) -> Connector:
        """
        Create a new Connector object with the same parameters as the current one.
        This is important in multi-threaded applications, where each thread should have its own Connector object.
        Be cautious when using this method, as it will create a new connection to the database, which will consume resources.
        Ideally, this method should be called once for each thread.

        Returns:
            Connector: Clone of original Connector
        """
        return type(self)(
            shared_data=self.shared_data,
            config=self.config,
            authenticate=self.should_authenticate)

    def create_new_connection(self):
        from aperturedb.CommonLibrary import issue_deprecation_warning
        issue_deprecation_warning(
            "Connector.create_new_connection", "Connector.clone")
        return self.clone()

    def get_last_response_str(self):
        return json.dumps(censor_tokens(self.response), indent=4, sort_keys=False)

    def print_last_response(self):

        print(self.get_last_response_str())

    def get_last_query_time(self):

        return self.last_query_time

    def get_response(self):

        return self.response

    def get_blobs(self):

        return self.blobs

    def last_query_ok(self):

        return (self.response_header is not None and self.response_header["status"] == 200
                and not is_error_status(self.check_status(self.response)))

    def check_status(self, json_res: Any) -> int:
        """Return the first failure, or the first result status if all succeeded.

        Missing or malformed responses return -2. Only command results carry
        statuses. Application properties can contain arbitrary nested JSON.
        """
        failed = getattr(json_res, "header", {}).get("status", 200) != 200
        first = STATUS_ERROR_DEFAULT
        if isinstance(json_res, list):
            for index, entry in enumerate(json_res):
                try:
                    _, detail = command_result(entry, index)
                except ValueError:
                    return STATUS_ERROR_DEFAULT
                if detail is None:
                    if not failed:
                        return STATUS_ERROR_DEFAULT
                    continue
                status = detail["status"]
                if is_error_status(status):
                    return status
                if index == 0:
                    first = status
        return STATUS_ERROR_DEFAULT if failed else first

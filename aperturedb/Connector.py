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
from typing import Optional, Any
from . import queryMessage
import sys
import os
import socket
import struct
import time
import json
import ssl
import logging
from datetime import datetime, timedelta

import keepalive

from threading import Lock
from types import SimpleNamespace
from dataclasses import dataclass, replace
from contextlib import contextmanager

from aperturedb._query_wire import (
    BufferedInput, ProtocolError, QueryResponse, HELLO_VERSION,
    LEGACY_HELLO_VERSION, MAX_BLOBS, buffered_response, native_response)
from aperturedb.Configuration import Configuration
from aperturedb.LoggingUtils import censor_tokens

logger = logging.getLogger(__name__)


PROTOCOL_VERSION = HELLO_VERSION
MESSAGE_LENGTH_FORMAT = '<I'
MESSAGE_LENGTH_SIZE = struct.calcsize(MESSAGE_LENGTH_FORMAT)

# Protocol types
PROTOCOL_TCP = 1
PROTOCOL_SSL = 2

DEFAULT_PORT = 55555
# aperturedb's param ADB_MAX_CONNECTION_MESSAGE_SIZE_MB = 2048 by default
DEFAULT_MAX_MESSAGE_SIZE_MB = 2048

# Query retry constants
DEFAULT_RETRY_INTERVAL_SECONDS = 1
DEFAULT_RETRY_MAX_ATTEMPTS = 3
DEFAULT_SESSION_EXPIRY_OFFSET_SEC = 10
DEFAULT_QUERY_CONNECTION_ERROR_SUPPRESSION_DELTA_SEC = 30

# Session renewal constants
RENEW_SESSION_MAX_ATTEMPTS = 3
RENEW_SESSION_RETRY_INTERVAL_SEC = 1

# Status codes
STATUS_OK = 0
STATUS_ERROR_DEFAULT = -2

# Transaction-level rejection codes. Both guarantee that no command ran.
CODE_UNAUTHENTICATED = "unauthenticated"
CODE_TOKEN_EXPIRED = "token_expired"

SETUP_URL = "https://docs.aperturedata.dev/Setup/server/Local#run-aperturedb-along-with-webui-using-docker-compose"


class UnauthorizedException(Exception):
    pass


class UnauthenticatedException(Exception):
    pass


def _session_expiry_offset() -> int:
    return int(os.getenv("SESSION_EXPIRY_OFFSET_SEC",
                         DEFAULT_SESSION_EXPIRY_OFFSET_SEC))


@dataclass
class Session():
    """
    Credentials shared by a connector and its clones.

    ApertureDB 0.20 issues a session token with a refresh token. ApertureDB 1.0
    issues a signed token without a refresh token (``refresh_token`` is None).
    Its lifetime (``session_token_ttl``) is the ``token_lifetime`` the client
    asked for. Without one the token never expires, and the lifetime is None.
    """

    session_token:      str
    refresh_token:      Optional[str]
    session_token_ttl:  Optional[int]
    refresh_token_ttl:  Optional[int]
    session_started:    time.time = time.time()

    @property
    def signed(self) -> bool:
        return self.refresh_token is None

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

    It lets the client execute any JSON query based on the [ApertureDB query language specification](/query_language/Overview/API%20Description)
    It manages the TCP connection to the database.

    !!! note
        - The connection is established only when a query is run.
        - A new connection is established for each instance that runs a query, and gets closed explicitly by calling `close()` or at destruction.

    Args:
        host (str): Address of the host to connect to.
        port (int): Port to connect to.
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
        token_lifetime (int): Seconds each token from a password login stays
            valid. Requires ApertureDB 1.0.0 or later; when unset, tokens never
            expire. The SDK logs in again shortly before the token expires, or
            when the server rejects it.

    The Configuration class options:
    host,port,user,password,token,use_ssl,use_keepalive,retry_interval_seconds,retrun_max_attempts
    are all ignored in the initializer if a config or key is passed in.
    token_lifetime, when given, overrides the value of a config or key.

    If a key is passed in, it is chosen over a config.

    shared_data and authenticate are not Configuration class based options, and
    have no overrides.

    """

    def __init__(self, host="localhost", port=DEFAULT_PORT,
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
                 token_lifetime: Optional[int] = None):
        """
        Constructor for the Connector class.
        """
        self.connected = False
        self.last_response = ''
        self.last_query_time = 0
        self.authenticated = False
        self.last_query_timestamp = None
        # suppress connection warnings which occur more than this time
        # after the last query
        self.query_connection_error_suppression_delta = timedelta(
            seconds=DEFAULT_QUERY_CONNECTION_ERROR_SUPPRESSION_DELTA_SEC)

        # we either have a config ( as a key or as object ) or not.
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

        # now we do.
        self.host = self.config.host
        self.port = self.config.port
        self.use_ssl = self.config.use_ssl
        self.use_keepalive = self.config.use_keepalive
        self.token = self.config.token
        self.conn = None
        self._hello_version = None
        self._wire_input = None
        self._query_lock = Lock()
        self._query_lease = None
        self._active_response = None

        if shared_data is None:
            self.shared_data = SimpleNamespace()
            self.shared_data.session = None
            self.shared_data.lock = Lock()
        else:
            self.shared_data = shared_data

        self.should_authenticate = authenticate
        # One time flag to indicate if we ever connected,
        # to prevent logging of connection errors on first connect.
        self._ever_connected = False

        if connect:
            self.connect()

    def authenticate(self, shared_data, user, password, token):
        """
        Authenticate if this connector and its clones have no shared session.
        Called automatically by query().
        """
        self.shared_data = shared_data
        with shared_data.lock:
            if shared_data.session is None:
                self._authenticate(user, password, token)
            self.authenticated = True
            return shared_data.session

    @property
    def hello_version(self):
        self._ensure_connection()
        return self._hello_version

    def _close_transport(self):
        connection, self.conn = getattr(self, 'conn', None), None
        if connection is not None:
            try:
                connection.close()
            except OSError:
                pass
        self.connected = False
        self._hello_version = None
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

    @staticmethod
    def _receive_exact(connection, size):
        result = bytearray()
        while len(result) < size:
            packet = connection.recv(size - len(result))
            if not packet:
                raise ProtocolError("Incomplete hello message")
            result.extend(packet)
        return bytes(result)

    def _send_msg(self, data):
        if len(data) > self._message_limit() or len(data) >= 1 << 32:
            raise ValueError("Query exceeds the configured message size limit")
        self.conn.sendall(struct.pack(MESSAGE_LENGTH_FORMAT, len(data)))
        self.conn.sendall(data)

    def _recv_msg(self):
        size = struct.unpack(MESSAGE_LENGTH_FORMAT,
                             self._wire_input.exact(MESSAGE_LENGTH_SIZE))[0]
        if size > self._message_limit():
            raise ProtocolError(
                "Response exceeds the configured message size limit")
        return self._wire_input.exact(size)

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
        # The hello version tells which login the server expects.
        self._ensure_connection("Initial connection from authentication")
        if self._hello_version == LEGACY_HELLO_VERSION:
            if lifetime is not None:
                raise ValueError(
                    "token_lifetime requires ApertureDB 1.0.0 or later")
            self._authenticate_session(user, password, token)
        else:
            self._authenticate_signed(user, password, token, lifetime)

    def _send_authenticate(self, arguments):
        # Authentication runs under the shared session lock. A transport
        # reconnect must not try to renew the session and acquire it again.
        response, _ = self._query([{"Authenticate": arguments}],
                                  try_resume=False)

        if not isinstance(response, (list, tuple)) or not response or \
                not isinstance(response[0], dict) or \
                "Authenticate" not in response[0]:
            raise Exception(
                "Unexpected response from server upon authenticate request: " +
                str(censor_tokens(response)))
        session_info = response[0]["Authenticate"]
        if session_info["status"] != STATUS_OK:
            raise Exception(session_info["info"])
        return session_info

    def _authenticate_session(self, user, password, token):
        # ApertureDB 0.20: a session with a refresh token.
        arguments = {}
        if user is not None:
            arguments["username"] = user

        if password:
            arguments["password"] = password
        else:
            arguments["token"] = token

        session_info = self._send_authenticate(arguments)
        self.shared_data.session = Session(
            session_info["session_token"],
            session_info["refresh_token"],
            session_info["session_token_expires_in"],
            session_info["refresh_token_expires_in"],
            time.time())

    def _authenticate_signed(self, user, password, token, lifetime):
        # ApertureDB 1.0: a signed token, without a refresh token or expiry.
        if not password:
            if lifetime is not None:
                raise ValueError(
                    "token_lifetime applies only to password login; "
                    "a configured token keeps the lifetime it was created with")
            # Authenticate does not accept signed tokens: send it with queries.
            self.shared_data.session = Session(
                token, None, None, None, time.time())
            return

        arguments = {}
        if user is not None:
            arguments["username"] = user
        arguments["password"] = password
        if lifetime is not None:
            arguments["token_lifetime"] = lifetime

        # The server starts the lifetime when it receives the login, so
        # timing from the request keeps the local estimate on the early side.
        started = time.time()
        session_info = self._send_authenticate(arguments)
        signed_token = session_info.get("token")
        if not isinstance(signed_token, str) or not signed_token:
            raise Exception(
                "Unexpected response from server upon authenticate request: " +
                str(censor_tokens(session_info)))
        self.shared_data.session = Session(
            signed_token, None, lifetime, None, started)

    @staticmethod
    def _is_session_rejected(response):
        # This transaction-level rejection guarantees commands did not run.
        # Command errors, including permission errors, must not be retried.
        if not isinstance(response, dict) or response.get("status") != -1:
            return False
        if "code" in response:
            return response["code"] in (CODE_UNAUTHENTICATED, CODE_TOKEN_EXPIRED)
        return response.get("info") == "Not Authenticated!"

    @staticmethod
    def _is_authentication_query(query):
        # A rejected explicit login or refresh is a credential failure. Those
        # commands do not use the request's current session for authorization.
        if isinstance(query, str):
            try:
                query = json.loads(query)
            except (TypeError, ValueError):
                return False
        return isinstance(query, (list, tuple)) and len(query) == 1 and \
            isinstance(query[0], dict) and \
            any(name in query[0] for name in ("Authenticate", "RefreshToken"))

    def _check_session_status(self, rejected_session=None, rejection=None):
        with self.shared_data.lock:
            session = self.shared_data.session
            if session is not None and (session is rejected_session or
                                        not session.valid()):
                # Another connector may have renewed this shared session while
                # we waited for the lock or for a rejected query's response.
                if not session.signed:
                    self._refresh_token()
                elif self.config.password:
                    # Signed tokens have no refresh token: log in again.
                    self._login_again()
                else:
                    self._reject_configured_token(rejection)

    @staticmethod
    def _reject_configured_token(rejection):
        # Authenticate does not accept signed tokens, so the client cannot
        # replace a configured one. Retrying with the same token cannot help.
        if isinstance(rejection, dict) and \
                rejection.get("code") == CODE_TOKEN_EXPIRED:
            raise UnauthenticatedException(
                "The configured token has expired. Create a new token.")
        info = rejection.get("info") if isinstance(rejection, dict) else None
        raise UnauthenticatedException(
            "The server rejected the configured token" +
            (f": {info}" if info else "."))

    def _login_again(self):
        # The caller already holds the shared lock.
        self.authenticated = False
        self.shared_data.session = None
        self._authenticate(self.config.username,
                           self.config.password, self.token)
        self.authenticated = True

    def _refresh_token(self):
        query = [{
            "RefreshToken": {
                "refresh_token": self.shared_data.session.refresh_token
            }
        }]

        response, _ = self._query(query, [], try_resume=False)

        if logger.isEnabledFor(logging.INFO):
            logger.info(
                f"Refresh token response: \r\n{censor_tokens(response)}")
        session_info = None
        if isinstance(response, (list, tuple)) and len(response) == 1 and \
                isinstance(response[0], dict):
            session_info = response[0].get("RefreshToken")

        if self._is_session_rejected(response) or (
                isinstance(session_info, dict) and
                session_info.get("status") is not None and
                session_info["status"] != STATUS_OK):
            # Revocation and session rotation can invalidate refresh tokens before
            # their TTL expires. Both transaction and command rejection formats
            # require login with the configured password or personal token.
            self._login_again()
            return

        if not isinstance(session_info, dict) or \
                session_info.get("status") != STATUS_OK:
            raise UnauthorizedException(censor_tokens(response))

        self.shared_data.session = Session(
            session_info["session_token"],
            session_info["refresh_token"],
            session_info["session_token_expires_in"],
            session_info["refresh_token_expires_in"],
            time.time())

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
        protocol = PROTOCOL_SSL if self.use_ssl else PROTOCOL_TCP
        # Start one version behind: 0.20 accepts this, and 1.0 deliberately
        # returns a v2 hint without blacklisting the connecting client.
        version = LEGACY_HELLO_VERSION
        for attempt in range(2):
            connection = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.conn = connection
            try:
                connection.setsockopt(socket.SOL_TCP, socket.TCP_NODELAY, 1)
                if self.use_keepalive:
                    keepalive.set(connection)
                if sys.platform.startswith('linux'):
                    connection.setsockopt(
                        socket.SOL_TCP, socket.TCP_QUICKACK, 1)
                connection.settimeout(10)
                connection.connect((self.host, self.port))
                connection.sendall(struct.pack('<III', 8, version, protocol))
                size, supported, selected = struct.unpack(
                    '<III', self._receive_exact(connection, 12))
                if size != 8 or supported not in (1, 2) or selected not in (0, 1, 2):
                    raise ProtocolError("Unsupported or invalid server hello")
                if supported == HELLO_VERSION and version == LEGACY_HELLO_VERSION:
                    if selected != 0:
                        raise ProtocolError(
                            "Invalid server version-discovery reply")
                    connection.close()
                    self.conn = None
                    version = HELLO_VERSION
                    continue
                if supported != version or selected != protocol:
                    raise ProtocolError(
                        "Server did not accept the requested transport")
                if self.use_ssl:
                    context = self._build_ssl_context()
                    connection = context.wrap_socket(
                        connection,
                        server_hostname=self.host if self.config.verify_hostname else None)
                    self.conn = connection
                connection.settimeout(None)
                self._hello_version = supported
                self._wire_input = BufferedInput(connection.recv)
                self.connected = True
                self._ever_connected = True
                return
            except BaseException:
                self._close_transport()
                raise
        raise ProtocolError("Server hello negotiation did not complete")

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
            except (ProtocolError, ssl.SSLCertVerificationError, FileNotFoundError):
                raise
            except OSError as error:
                self._close_transport()
                if maximum and attempts >= maximum:
                    raise ConnectionError(
                        f"Could not connect to ApertureDB {self.config}; "
                        f"self.connected=False, attempts={attempts}: {error}") from error
                logger.warning("Connection attempt failed for %s%s", self.config,
                               f" ({details})" if details else "")
                time.sleep(self.config.retry_interval_seconds)

    def connect(self, details: str = None):
        if getattr(self, '_active_response', None) is not None:
            raise RuntimeError(
                "Finish or close the active query stream before reconnecting")
        self._close_transport()
        self._ensure_connection(details)

    def _prepare_query(self, query):
        # Helpers choose version-aware command forms before reaching transport.
        # Explicit user queries are never silently rewritten.
        return query

    def _start_query_response(self, query_str, blobs, release):
        session = self.shared_data.session
        token = "" if session is None else session.session_token
        limit = self._message_limit()
        if self._hello_version == LEGACY_HELLO_VERSION:
            request = queryMessage.queryMessage()
            request.json = query_str
            request.token = token
            request.blobs.extend(blobs)
            self._send_msg(request.SerializeToString())
            message = queryMessage.queryMessage()
            data = self._recv_msg()
            try:
                queryMessage.ParseFromString(message, data)
                metadata = json.loads(message.json)
                if not isinstance(metadata, (dict, list)):
                    raise ValueError("Expected a response array or object")
            except Exception as error:
                raise ProtocolError("Invalid legacy query response") from error
            return buffered_response(metadata, list(message.blobs), release)

        token_json = json.dumps(token, ensure_ascii=False).encode('utf-8')
        query_json = query_str.encode('utf-8')
        size = len(token_json) + 1 + len(query_json) + 4
        size += sum(8 + len(blob) for blob in blobs)
        if len(blobs) > MAX_BLOBS or size > limit:
            raise ValueError("Query exceeds the configured message size limit")
        self.conn.sendall(token_json + b' ' + query_json)
        self.conn.sendall(struct.pack('!I', len(blobs)))
        for blob in blobs:
            self.conn.sendall(struct.pack('!Q', len(blob)))
            self.conn.sendall(blob)
        return native_response(self._wire_input, limit, release)

    def _open_query_stream(self, query, blob_array=None):
        if not self._query_lock.acquire(blocking=False):
            raise RuntimeError(
                "Finish or close the active query stream before another query")
        lease = object()
        self._query_lease = lease
        state = {'ready': False, 'outcome': None}

        def release(success):
            if not state['ready']:
                state['outcome'] = success
                return
            if self._query_lease is lease:
                self._active_response = None
                try:
                    if not success:
                        self._close_transport()
                finally:
                    self._query_lease = None
                    self._query_lock.release()

        try:
            self._ensure_connection("Initial connection from query")
            query = self._prepare_query(query)
            query_str = query if isinstance(
                query, str) else json.dumps(query, default=str)
            blobs = [] if blob_array is None else [
                bytes(blob) for blob in blob_array]
            try:
                response = self._start_query_response(
                    query_str, blobs, release)
            except OSError as error:
                if isinstance(error, ConnectionError):
                    raise
                raise ConnectionError(
                    "Query transport failed; the request was not replayed") from error
            self.last_response = response.json
            self._active_response = None if response.closed else response
            state['ready'] = True
            if state['outcome'] is not None:
                release(state['outcome'])
            return response
        except BaseException:
            state['ready'] = True
            release(False)
            raise

    def _query(self, query, blob_array=None, try_resume=True):
        # Session rejection can be retried by query(); uncertain transport
        # failures cannot. Even sendall() may have delivered a committed write.
        del try_resume
        with self._open_query_stream(query, blob_array) as response:
            return response.json, [blob.read() for blob in response.blobs]

    @contextmanager
    def query_stream(self, q, blobs=None):
        """Execute a query with JSON metadata and lazy ordered output blobs.

        Args:
            q (list | str): Command array or its JSON representation.
            blobs (list[bytes], optional): Ordered input blobs.

        Yields:
            QueryResponse: JSON metadata and ordered ``ResponseBlob`` objects.

        Example:
            ```python
            with db.query_stream(query) as result:
                print(result.json)
                for blob in result.blobs:
                    for chunk in blob.iter_chunks():
                        output.write(chunk)
            ```

        Consume each blob before advancing to the next. Exiting with unread
        bytes closes the connection. A late storage or network error raises
        ``ConnectionError``; valid JSON alone does not mean the response is
        complete. Exhaust ``result.blobs`` even when no blobs are expected,
        so the response terminator is checked. Another query is rejected while a stream
        remains active. Clone the connector for concurrent work.

        Queries are never replayed after uncertain transport failures.
        """
        manage_session = self.should_authenticate and not self._is_authentication_query(
            q)
        query_session = None
        if manage_session:
            self._renew_session()
            query_session = self.authenticate(
                shared_data=self.shared_data, user=self.config.username,
                password=self.config.password, token=self.token)
        started = time.time()
        response = self._open_query_stream(q, blobs)
        try:
            if manage_session and query_session is not None and self._is_session_rejected(response.json):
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
            self.response = response.json
            yield response
        finally:
            response.close()
            if response.complete:
                self.last_query_time = time.time() - started
                self.last_query_timestamp = datetime.now()

    def query(self, q, blobs=[]):
        """
        Execute a query, authenticating or renewing the shared session as needed.

        If the server rejects the session before executing the query, renew the
        session and retry the query once. With ApertureDB 0.20, renewal uses the
        refresh token; if refresh is rejected, log in again with the configured
        password or personal token. With ApertureDB 1.0, renewal logs in again
        with the configured password, both shortly before ``token_lifetime``
        runs out and when the server reports ``token_expired``. A configured
        token cannot be renewed, so its rejection raises
        ``UnauthenticatedException``. Permission errors and failures of explicit
        Authenticate or RefreshToken queries are returned without this
        automatic retry.

        Args:
            q (json): native query to be sent
            blobs (list, optional): Blobs if needed with the query. Defaults to [].

        Raises:
            ConnectionError: Fatal error, connection to server lost

        Returns:
            _type_: _description_
        """
        manage_session = self.should_authenticate and not self._is_authentication_query(
            q)
        query_session = None
        if manage_session:
            self._renew_session()
            query_session = self.authenticate(
                shared_data=self.shared_data,
                user=self.config.username,
                password=self.config.password,
                token=self.token)

        try:
            start = time.time()
            self.response, self.blobs = self._query(
                q, blobs, try_resume=manage_session)
            if manage_session and query_session is not None and \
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
        except BaseException as e:
            logger.critical("Failed to query",
                            exc_info=True, stack_info=True)
            raise

    def _renew_session(self, rejected_session=None, rejection=None):
        count = 0
        while count < RENEW_SESSION_MAX_ATTEMPTS:
            try:
                self._check_session_status(rejected_session, rejection)
                break
            except UnauthorizedException as e:
                logger.warning(
                    f"[Attempt {count + 1} of "
                    f"{RENEW_SESSION_MAX_ATTEMPTS}] "
                    "Failed to refresh token.",
                    exc_info=True,
                    stack_info=True)
                count += 1
                if count == RENEW_SESSION_MAX_ATTEMPTS:
                    raise
                time.sleep(RENEW_SESSION_RETRY_INTERVAL_SEC)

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
        return json.dumps(censor_tokens(self.last_response), indent=4, sort_keys=False)

    def print_last_response(self):

        print(self.get_last_response_str())

    def get_last_query_time(self):

        return self.last_query_time

    def get_response(self):

        return self.response

    def get_blobs(self):

        return self.blobs

    # Return a flag on whether the last query succeeded:
    # i.e., all commands return status >= 0
    def last_query_ok(self):

        return self.check_status(self.response) >= 0

    def check_status(self, json_res: Any) -> int:
        """
        Returns the status of the first negative command response from the server,
        or the status of the first command if all are non-negative.
        Can traverse a JSON recursively to find the statuses.

        Args:
            json_res (Any): The actual response from the server.

        Returns:
            int: The value received from the server, or -2 if not found.
        """
        # Default status is -2, which is an error, but not a server error.
        status = STATUS_ERROR_DEFAULT
        if (isinstance(json_res, dict)):
            if ("status" not in json_res):
                for i, val in enumerate(json_res.values()):
                    st = self.check_status(val)
                    if i == 0:
                        status = st
                    if st < 0:
                        return st
            else:
                status = json_res["status"]
        elif (isinstance(json_res, (tuple, list))):
            for i, res in enumerate(json_res):
                st = self.check_status(res)
                if i == 0:
                    status = st
                if st < 0:
                    return st

        return status

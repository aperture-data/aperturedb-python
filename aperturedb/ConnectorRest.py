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
from dataclasses import replace
import requests

from typing import Optional

from aperturedb import _protocol_v1
from aperturedb.Connector import Connector
from aperturedb.Configuration import Configuration
from aperturedb._query_wire import (
    ProtocolError, PROTOCOL_VERSION, RequestBody, http_response)


class ConnectorRest(Connector):
    """
    **Class to use ApertureDB's REST interface**

    This class is used to connect to ApertureDB using the REST interface.

    Args:
        host (str): Address of the host to connect to.
        port (int): Port to connect to.
        user (str): Username to specify while establishing a connection.
        password (str): Password to specify while connecting to ApertureDB.
        token (str): Token to use while connecting to the database.
        use_ssl (bool): Use SSL to encrypt communication with the database.
        key (str): Aperture Key, configuration as a deflated compressed string
        token_lifetime (int): Seconds each token from a password or personal-token login stays
            valid; see `Connector`.
    """

    def __init__(self, host="localhost", port=None,
                 user="", password="", token="",
                 use_ssl=True, ca_cert=None, verify_hostname=True, shared_data=None,
                 config: Optional[Configuration] = None,
                 key: Optional[str] = None,
                 authenticate: bool = True,
                 token_lifetime: Optional[int] = None):
        self.use_keepalive = False
        if port is None:
            port = Configuration.config_default_port(
                use_rest=True, use_ssl=use_ssl)
        super().__init__(
            host=host,
            port=port,
            user=user,
            password=password,
            token=token,
            use_ssl=use_ssl,
            ca_cert=ca_cert,
            verify_hostname=verify_hostname,
            shared_data=shared_data,
            authenticate=authenticate,
            config=config,
            key=key,
            token_lifetime=token_lifetime)

        self.config = replace(self.config, use_rest=True)

        self.http_session = requests.Session()
        self.url = ('https' if self.use_ssl else 'http') + \
            '://' + self.host + ':' + str(self.port) + '/api/'

    def close(self):
        if hasattr(self, 'http_session') and self.http_session is not None:
            self.http_session.close()
            self.http_session = None
        super().close()

    def _post(self, query_str, blobs, *, discover=False):
        headers = {}
        session = self.shared_data.session
        if not discover and session is not None:
            headers['Authorization'] = "Bearer " + session.session_token
        if self._protocol_version == _protocol_v1.VERSION:
            payload = {"files": _protocol_v1.http_files(
                query_str, blobs, self._message_limit())}
        else:
            body = RequestBody(query_str, blobs, self._message_limit())
            headers.update({"Content-Type": "application/json",
                            "ApertureDB-Version": str(PROTOCOL_VERSION),
                            "ApertureDB-Array-Size": str(len(body.array)),
                            "ApertureDB-Blob-Count": str(len(body.records))})
            payload = {"data": body}
        return self.http_session.post(
            self.url, headers=headers, **payload, stream=True,
            allow_redirects=False, timeout=10 if discover else None,
            verify=(self.config.ca_cert or True) if self.use_ssl and self.config.verify_hostname else False)

    def _read_http_response(self, response, release):
        def finished(success):
            try:
                response.close()
            except BaseException:
                release(False)
                raise
            else:
                release(success)

        if self._protocol_version == _protocol_v1.VERSION:
            return _protocol_v1.http_response(response, self._message_limit(), finished)
        return http_response(response, self._message_limit(), finished)

    def _start_query_response(self, query_str, blobs, release):
        response = self._post(query_str, blobs)
        try:
            return self._read_http_response(response, release)
        except BaseException:
            response.close()
            raise

    def _connect(self):
        if self.http_session is None:
            self.http_session = requests.Session()
        # Probe with an empty query before sending credentials or user commands.
        # A bare 400 warrants a v1 probe, never a retry of an actual query.
        self._protocol_version = PROTOCOL_VERSION
        response = self._post("[]", [], discover=True)
        if response.status_code == 400 and not any(
                key.lower().startswith("aperturedb-") for key in response.headers):
            response.close()
            self._protocol_version = _protocol_v1.VERSION
            response = self._post("[]", [], discover=True)
        try:
            with self._read_http_response(response, lambda _: None) as stream:
                if next(stream.blobs, None) is not None:
                    raise ProtocolError(
                        "Protocol discovery returned unexpected blobs")
            self.connected = True
        finally:
            response.close()

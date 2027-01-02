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
import time

import requests
from urllib3.util import Timeout

from typing import Optional

from aperturedb.Connector import Connector
from aperturedb.Configuration import Configuration
from aperturedb._query_wire import PROTOCOL_VERSION, RequestBody, http_response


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
        query_timeout (float): Seconds each query may take; see `Connector`.
    """

    def __init__(self, host="localhost", port=None,
                 user="", password="", token="",
                 use_ssl=True, ca_cert=None, verify_hostname=True, shared_data=None,
                 config: Optional[Configuration] = None,
                 key: Optional[str] = None,
                 authenticate: bool = True,
                 token_lifetime: Optional[int] = None,
                 query_timeout: Optional[float] = None):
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
            token_lifetime=token_lifetime,
            query_timeout=query_timeout)

        self.config = replace(self.config, use_rest=True)

        self.http_session = requests.Session()
        self.url = ('https' if self.use_ssl else 'http') + \
            '://' + self.host + ':' + str(self.port) + '/api/'

    def _close_transport(self):
        if hasattr(self, 'http_session') and self.http_session is not None:
            self.http_session.close()
            self.http_session = None
        super()._close_transport()

    def _post(self, query_str, blobs, deadline=None):
        body = RequestBody(query_str, blobs, self._message_limit(), deadline)
        headers = {"Content-Type": "application/json",
                   "ApertureDB-Version": str(PROTOCOL_VERSION),
                   "ApertureDB-Array-Size": str(len(body.array)),
                   "ApertureDB-Blob-Count": str(len(body.records))}
        session = self.shared_data.session
        if session is not None:
            headers['Authorization'] = "Bearer " + session.session_token
        return self.http_session.post(
            self.url, headers=headers, data=body, stream=True,
            allow_redirects=False,
            timeout=None if deadline is None else Timeout(
                total=deadline.remaining()),
            verify=(self.config.ca_cert or True) if self.use_ssl and self.config.verify_hostname else False)

    def _read_http_response(self, response, release, deadline=None, started=None):
        def finished(success):
            try:
                response.close()
            except BaseException:
                release(False)
                raise
            else:
                release(success)

        return http_response(response, self._message_limit(), finished, deadline, started)

    def _start_query_response(self, query_str, blobs, release):
        deadline, started = self._deadline, time.monotonic()
        response = self._post(query_str, blobs, deadline)
        try:
            return self._read_http_response(
                response, release, deadline, started)
        except BaseException:
            response.close()
            raise

    def _connect(self):
        # requests establishes the connection on the first HTTP request.
        if self.http_session is None:
            self.http_session = requests.Session()
        self.connected = True

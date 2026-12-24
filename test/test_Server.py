from aperturedb.types import QueryResults
import pytest
from aperturedb.Connector import Connector
from aperturedb.QueryError import QueryError
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.ParallelLoader import ParallelLoader
import dbinfo
import pandas as pd

import logging
logger = logging.getLogger(__name__)


class TestBadResponses():

    def test_Error_code_2(self, db: Connector, insert_data_from_csv, monkeypatch):
        count = 0
        original_q = db._query

        def test_response_half_exist(a: Connector, query, blobs=None):
            nonlocal count
            if "AddImage" not in query[0]:
                count += 1
                resp = original_q(query, blobs)
                return resp
            response = []
            for i in range(len(query)):
                result = {"info": "A matching object already exists.",
                          "status": 2} if i % 2 == 0 else {"status": 0}
                response.append({"AddImage": result})

            return QueryResults(response, {"version": 3, "status": 200, "outcome": "applied"}), []
        monkeypatch.setattr(Connector, "_query", test_response_half_exist)
        monkeypatch.setattr(ParallelLoader, "get_existing_indices", lambda x: {
                            "entity": {"_Image": {"id"}}})
        data, loader = insert_data_from_csv(
            in_csv_file = "./input/images.adb.csv")
        assert loader.error_counter == 0
        assert loader.get_succeeded_queries() == len(data)
        assert loader.get_succeeded_commands() == len(data)

    def test_Error_code_3(self, db: Connector, insert_data_from_csv, monkeypatch):
        count = 0
        original_q = db._query

        def test_response_half_non_unique(a: Connector, query, blobs=None):
            nonlocal count
            if "AddImage" not in query[0]:
                count += 1
                resp = original_q(query, blobs)
                return resp
            results = [{"AddImage": None} for _ in query]
            results[0]["AddImage"] = {
                "info": "Expected one match, found two.", "status": 3}
            return QueryResults(results, {"version": 3, "status": 409, "outcome": "rolled_back",
                                          "code": "unexpected_count"}), []

        monkeypatch.setattr(Connector, "_query", test_response_half_non_unique)
        monkeypatch.setattr(ConnectorRest, "_query",
                            test_response_half_non_unique)
        monkeypatch.setattr(ParallelLoader, "get_existing_indices", lambda x: {
                            "entity": {"_Image": {"id"}}})
        input_data = pd.read_csv("./input/images.adb.csv")
        data, loader = insert_data_from_csv(
            in_csv_file="./input/images.adb.csv",
            expected_error_count=len(input_data)
        )
        assert loader.error_counter == len(loader.get_times()) > 0, (
            f"Error counter: {loader.error_counter=}"
        )
        assert loader.get_succeeded_queries(
        ) == 0, f"Queries: {loader.get_succeeded_queries()=}"
        assert loader.get_succeeded_commands(
        ) == 0, f"Commands: {loader.get_succeeded_commands()=}"

    def test_AuthFailure(self, monkeypatch):

        def failed_auth_query(conn_obj, ignored_query, blobs=None):
            # generate a response from the server which is not the expected Auth result.
            # _query returns the server response json and an array of blobs.
            return QueryResults([{"Authenticate": {"info": "Login failed.", "status": -1}}],
                                {"version": 3, "status": 401, "outcome": "rejected",
                                 "code": "unauthenticated"}), []

        monkeypatch.setattr(Connector, "_query", failed_auth_query)

        with pytest.raises(QueryError) as conn_exception:
            db = Connector(
                host = dbinfo.DB_TCP_HOST,
                port = dbinfo.DB_TCP_PORT,
                user = dbinfo.DB_USER,
                password = dbinfo.DB_PASSWORD,
                use_ssl = True,
                ca_cert = dbinfo.CA_CERT)
            db.query([{
                "FindImage": {
                    "limit": 5,
                    "results": {"count": True}
                }
            }])

        assert conn_exception.value.info == "Login failed."

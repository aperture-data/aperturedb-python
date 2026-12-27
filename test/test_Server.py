from aperturedb.types import QueryResults
import pytest
from aperturedb.Connector import Connector
from aperturedb.QueryError import QueryError
import dbinfo


class TestBadResponses:

    def test_Error_code_2(self, insert_data_from_csv, media_csv):
        images = media_csv / "images.adb.csv"
        existing, _ = insert_data_from_csv(images, rec_count=5)
        rows, loader = insert_data_from_csv(images)
        assert loader.error_counter == 0
        assert loader.get_objects_existed() == len(existing) == 5
        assert loader.get_succeeded_queries() == len(rows) == 10
        assert loader.get_succeeded_commands() == len(rows)

    def test_Error_code_3(self, db, insert_data_from_csv, media_csv, utils):
        # Two images match the second box. Its unique lookup must roll
        # back the first box in the same transaction.
        insert_data_from_csv(media_csv / "images.adb.csv", rec_count=2)
        result, _ = db.query([{"AddImage": {
            "class": "Photos", "properties": {"id": 1}, "format": "png",
        }}], [(media_csv / "photo.png").read_bytes()])
        assert result[0]["AddImage"]["status"] == 0
        errors = []
        _, loader = insert_data_from_csv(
            media_csv / "bboxes.adb.csv", rec_count=2,
            expected_error_count=2, error_handler=errors.append)
        error, = errors
        assert error.command == "FindImage"
        assert error.status == 3
        assert error.input_index == 1
        assert error.code == "unexpected_count"
        assert error.outcome == "rolled_back"
        assert loader.error_counter == len(loader.get_times()) == 1
        assert loader.get_succeeded_queries() == 0
        assert loader.get_succeeded_commands() == 0
        assert utils.count_bboxes() == 0

    def test_AuthFailure(self, monkeypatch):

        def failed_auth_query(conn_obj, ignored_query, blobs=None):
            # generate a response from the server which is not the expected Auth result.
            # _query returns the server response json and an array of blobs.
            return QueryResults([{"Authenticate": {"info": "Login failed.", "status": -1}}],
                                {"version": 4, "status": 401, "outcome": "rejected",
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

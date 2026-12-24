from aperturedb.Connector import Connector


class TestConnector:
    def test_check_status_mixed(self):
        # We don't need a real connection, just the check_status method
        connector = Connector(connect=False)

        # Test case 1: all ok
        res1 = [{"FindImage": {"status": 0}}, {"FindImage": {"status": 0}}]
        assert connector.check_status(res1) == 0

        # Test case 2: first is ok, second is negative
        res2 = [{"FindImage": {"status": 0}}, {
            "FindImage": {"status": -4, "info": "File missing"}}]
        assert connector.check_status(res2) == -4

        # Test case 3: first is negative, second is ok
        res3 = [{"FindImage": {"status": -1, "info": "File missing"}},
                {"FindImage": {"status": 0}}]
        assert connector.check_status(res3) == -1

        records = [{"FindEntity": {"status": 0, "entities": [{"status": -1}]}}]
        assert connector.check_status(records) == 0
        assert connector.check_status(
            {"status": 3, "info": "Expected one match."}) == -2

    def test_invalid_results_do_not_look_successful(self):
        connector = Connector(connect=False)
        assert not connector.last_query_ok()
        for response in ([], {"status": 0}, {"FindEntity": {"status": 0}},
                         [{"FindEntity": {"entities": [{"status": 0}]}}],
                         [{"FindEntity": {"status": False}}],
                         [{"FindEntity": {"status": 0}}, {"AddEntity": None}],
                         [{"FindEntity": {"status": 0, "code": "internal_error"}}],
                         [{"FindImage": {"status": 0}, "FindEntity": {"status": -4}}],
                         [{"FindEntity": {"status": -1}}]):
            assert connector.check_status(response) == -2

    def test_close_partially_initialized(self):
        # Test that close() does not throw if called before self.conn is set.
        # This simulates a failure in __init__ followed by __del__ calling close().
        class UninitializedConnector(Connector):
            def __init__(self):
                # Deliberately avoid calling super().__init__() so self.conn is never set
                pass

        connector = UninitializedConnector()
        # Should not raise AttributeError
        connector.close()
        assert getattr(connector, "connected", True) is False

from itertools import combinations
import logging
import pytest
from aperturedb.EntityDataCSV import EntityDataCSV
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuery import ParallelQuery
from aperturedb.ParallelQuerySet import ParallelQuerySet
from aperturedb.Subscriptable import Subscriptable
from aperturedb.Connector import Connector
import math

logger = logging.getLogger(__name__)


class EntityWithResponseDataCSV(EntityDataCSV):
    def __init__(self, filename, requests, responses):
        super().__init__(filename)
        self.requests = requests
        self.responses = responses
        self.input_indices = []

    def response_handler(self, request, input_blob, response, output_blob, input_index):
        self.input_indices.append(input_index)
        self.requests.append(request)
        self.responses.append(response)


class GeneratorWithNCommands(Subscriptable):
    def __init__(self, commands_per_query=1, blobs_per_query=0, elements=100) -> None:
        super().__init__()
        self.commands_per_query = commands_per_query
        self.blobs_per_query = blobs_per_query
        self.elements = elements

    def __len__(self):
        return self.elements

    def getitem(self, subscript):
        query = [{"AddBlob": {"class": "File"}} if i < self.blobs_per_query
                 else {"FindEntity": {}} for i in range(self.commands_per_query)]
        blobs = [bytes([i]) for i in range(self.blobs_per_query)]
        return query, blobs


class QGPersons(Subscriptable):
    def __init__(self, requests, responses, cpq, response_blobs) -> None:
        super().__init__()
        self.requests = requests
        self.responses = responses
        self.response_blobs = response_blobs
        self.cpq = cpq

    def __len__(self):
        return math.ceil(10 / self.cpq)

    def getitem(self, subscript):
        query = []
        for i in range(self.cpq):
            query.append(
                {
                    "FindEntity": {
                        "with_class": "Person",
                        "results": {
                            "all_properties": True
                        },
                        "constraints": ["all", ["$age", ">=", (subscript * self.cpq + i) * 10], ["$age", "<", (subscript * self.cpq + 1 + i) * 10]]
                    }
                }
            )
            if subscript * self.cpq + 1 + i == 10:
                break
        return query, []

    def response_handler(self, request, input_blob, response, output_blob, input_index):
        self.requests.append(request)
        self.responses.append(response)
        if output_blob is not None and len(output_blob) > 0:
            self.response_blobs.append(output_blob)


class QGPersonsBadHandler(QGPersons):
    def response_handler(self, request, input_blob):
        raise AssertionError("An invalid callback must not be invoked")


class QGPersonsIndex(QGPersons):
    def response_handler(self, request, input_blob, response, output_blob, input_index):
        self.requests[input_index] = request
        self.responses[input_index] = response
        if output_blob is not None and len(output_blob) > 0:
            self.response_blobs[input_index] = output_blob


class QGImages(QGPersons):
    def getitem(self, subscript):
        query = []
        for i in range(self.cpq):
            q = {
                "FindImage": {
                    "blobs": True
                }
            }
            query.append(q)
        return query, []

# mimics a Entity connected to an Image


class QGSetPersonAndImages(Subscriptable):
    def __init__(self, requests, responses, max_commands, request_blobs) -> None:
        super().__init__()
        self.requests = requests
        self.responses = responses
        self.request_blobs = request_blobs
        self.input_indices = {}
        self.max_commands = max_commands

    def __len__(self):
        return self.max_commands

    def getitem(self, subscript):
        query_set = []
        entityquery = {
            "AddEntity": {
                "with_class": "Person",
                "properties": {
                    "age": (subscript + 20)
                },
                "constraint": {
                    "age": ["==", (subscript + 20)]
                }
            }
        }
        # add image if entity doesn't exist.
        image_constraint = {"results": {0: {"status": ["!=", 2]}}}

        imagequery = {
            "AddImage": {
                "properties": {
                    "type": "portrait",
                    "age": (subscript + 20)
                }
            }
        }
        query_set.append(entityquery)
        query_set.append([image_constraint, imagequery])

        entity_blobs = []
        image_blobs = [subscript]
        set_blobs = [entity_blobs, image_blobs]
        return [query_set], [set_blobs]

    def response_handler(self, set_id, request, input_blob, response, output_blob, input_index):
        self.input_indices.setdefault(set_id, []).append(input_index)
        if set_id not in self.requests:
            self.requests[set_id] = []
            self.responses[set_id] = []
            self.request_blobs[set_id] = []
        self.requests[set_id].append(request)
        self.responses[set_id].append(response)
        # we attach 1 input "blob",so take it out of the list.
        if input_blob is not None and len(input_blob) > 0:
            self.request_blobs[set_id].append(input_blob[0])


# Fake DB query.
def mock_query(self, request, blobs):
    self.response = [{k: {"status": 0} for k in c} for c in request]
    return self.response, []


def query_with_images(self, request, blobs):
    responses = [{"FindImage": {"returned": i + 1, "blobs_start": i * (i + 1) // 2,
                                "status": 0}} for i in range(len(request))]
    return responses, list(range(len(request) * (len(request) + 1) // 2))


def set_query(self, request, blobs):
    # Entity rows at odd positions already exist, so only even rows add images.
    return [{name: {"returned": i + 1, "status": 2 if name == "AddEntity" and i % 2 else 0}}
            for i, command in enumerate(request) for name in command], []


class TestResponseHandler():
    def cleanDB(self):
        # we no longer clean db since we insert no data, using mock instead.
        logger.debug(f"Cleaning existing data")
        self.requests = []
        self.responses = []

    @pytest.mark.parametrize("records_count", [(1), (99), (100)])
    def test_response_handler(self, records_count, db, utils, monkeypatch):
        monkeypatch.setattr(Connector, "query", lambda s,
                            r, b: mock_query(s, r, b))
        self.cleanDB()
        logger.warning(f"{records_count}")
        source = EntityWithResponseDataCSV(
            "./input/persons.adb.csv", self.requests, self.responses)
        persons = source[:records_count]
        loader = ParallelLoader(db)
        loader.ingest(persons, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert loader.error_counter == 0

        assert len(persons) == records_count
        assert sorted(source.input_indices) == list(range(records_count))
        logger.info(self.responses)
        assert len(self.responses) == records_count
        logger.info(self.requests)
        assert len(self.requests) == records_count

    @pytest.mark.parametrize("commands_blobs", list(combinations(range(1, 4), 2)))
    def test_varying_commands_blobs(self, db, commands_blobs, monkeypatch):
        monkeypatch.setattr(Connector, "query", lambda s,
                            r, b: mock_query(s, r, b))
        j, i = commands_blobs
        generator = GeneratorWithNCommands(i, j)
        querier = ParallelQuery(db, dry_run=True)
        querier.query(generator, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert querier.get_succeeded_commands() == i * len(generator)
        assert querier.get_succeeded_queries() == len(generator)

    @pytest.mark.parametrize("cpq", range(1, 11))
    def test_varying_response(self, db, utils, cpq):
        self.cleanDB()
        persons = EntityWithResponseDataCSV(
            "./input/persons.adb.csv", self.requests, self.responses)
        loader = ParallelLoader(db)
        loader.ingest(persons, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert loader.error_counter == 0

        dist = persons.df.groupby(persons.df.age // 10 * 10).count()
        logger.debug(dist["age"])

        self.requests = []
        self.responses = []
        self.response_blobs = []
        generator = QGPersons(self.requests, self.responses,
                              cpq, self.response_blobs)
        querier = ParallelQuery(db)
        querier.query(generator, batchsize=100,
                      numthreads=1,
                      stats=True)
        assert len(self.requests) == len(self.responses) == len(generator)
        dist_by_ages = {}
        for req, resp in zip(self.requests, self.responses):
            logger.debug(req)
            assert len(req) in [cpq, 10 % cpq]
            for rq, rr in zip(req, resp):
                for key in rq:
                    age_group = rq[key]["constraints"][1][2]
                    count = rr[key]["returned"]
                    dist_by_ages[age_group] = count
        logger.debug(dist_by_ages)
        for k in dist_by_ages:
            assert dist_by_ages[k] == dist["age"][k]

    def test_response_blobs(self, db, utils, monkeypatch):
        self.cleanDB()
        self.response_blobs = []
        generator = QGImages(self.requests, self.responses,
                             1, self.response_blobs)
        querier = ParallelQuery(db)
        monkeypatch.setattr(Connector, "query", query_with_images)
        querier.query(generator, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert len(self.responses) == len(generator)
        assert len(self.response_blobs) == len(self.responses)
        for i, resp in enumerate(self.responses):
            for key in resp[0]:
                assert resp[0][key]["returned"] == i + 1
                assert resp[0][key]["status"] == 0
                assert len(self.response_blobs[i]) == resp[0][key]["returned"]

    @pytest.mark.parametrize("max_commands", range(1, 7, 3))
    def test_set_response(self, db, utils, max_commands, monkeypatch):
        monkeypatch.setattr(Connector, "query", set_query)
        self.cleanDB()
        self.requests = {}
        self.responses = {}
        self.response_blobs = {}
        generator = QGSetPersonAndImages(self.requests, self.responses,
                                         max_commands, self.response_blobs)
        querier = ParallelQuerySet(db)
        querier.query(generator, batchsize=99,
                      numthreads=31,
                      stats=True)

        assert querier.error_counter == 0
        assert generator.input_indices == {
            0: list(range(max_commands)),
            1: list(range(0, max_commands, 2)),
        }
        for i, set_key in enumerate(self.responses):
            if set_key in self.response_blobs:
                expected_blobs = 0
                # each resp is the query response back from that query
                for j, resp in enumerate(self.responses[set_key]):
                    for part in resp:
                        key = list(part.keys())[0]
                        expected_status = 0
                        if key == "AddEntity" and j % 2 == 1:
                            expected_status = 2
                        assert part[key]["status"] == expected_status
                        if key == "AddImage":
                            assert (self.response_blobs[set_key][j]
                                    == j * 2)
                            expected_blobs = expected_blobs + 1
                        else:
                            assert part[key]["returned"] == j + 1
                assert len(self.response_blobs[set_key]) == expected_blobs

    @pytest.mark.parametrize("cpq", range(1, 3))
    def test_varying_response_w_index(self, db, utils, cpq):
        self.cleanDB()
        persons = EntityWithResponseDataCSV(
            "./input/persons.adb.csv", self.requests, self.responses)
        loader = ParallelLoader(db)
        loader.ingest(persons, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert loader.error_counter == 0

        self.requests = {}
        self.responses = {}
        self.response_blobs = {}
        generator = QGPersonsIndex(self.requests, self.responses,
                                   cpq, self.response_blobs)
        querier = ParallelQuery(db)
        querier.query(generator, batchsize=100,
                      numthreads=1,
                      stats=True)
        assert self.requests.keys() == self.responses.keys() == set(range(len(generator)))
        for reqk in self.requests:
            req = self.requests[reqk]
            age_group = req[0]["FindEntity"]["constraints"][1][2]
            # in QGPersonIndex, age_group[1] is created by taking index
            # and multiplying it by cqp and 10.
            assert reqk == (age_group // cpq // 10)

    def test_bad_responsehandler(self, db, utils, monkeypatch):
        monkeypatch.setattr(Connector, "query", lambda s,
                            r, b: mock_query(s, r, b))
        self.requests = []
        self.responses = []
        self.response_blobs = []
        generator = QGPersonsBadHandler(self.requests, self.responses,
                                        1, self.response_blobs)
        querier = ParallelQuery(db)
        querier.query(generator, batchsize=99,
                      numthreads=31,
                      stats=True)
        assert querier.error_counter != 0

    def test_issue_181_example(self, db, monkeypatch):
        from aperturedb.QueryGenerator import QueryGenerator
        from aperturedb.ParallelQuery import ParallelQuery
        from aperturedb.Connector import Connector

        class UpdateAndCheckImageLabel(QueryGenerator):
            def __init__(self, imgids, field, new_labels, changed_ids):
                self.field = field
                self.imgids = imgids
                self.new_labels = new_labels
                self.changed_ids = changed_ids

            def __len__(self):
                return len(self.imgids)

            def getitem(self, idx):
                image_id = self.imgids[idx]
                label = self.new_labels[idx]

                q = [{
                    "FindImage": {
                        "blobs": False,
                        "constraints": ["all", ["$image_id", "==", image_id], ["$" + self.field, "!=", label]],
                        "results": {
                            "count": True,
                            "list": ["image_id"]
                        }
                    }
                }, {
                    "UpdateImage": {
                        "constraints": ["$image_id", "==", image_id],
                        "properties": {
                            self.field: label
                        }
                    }
                }]
                return q, []

            def response_handler(self, q, b, r, r_b, input_index):
                try:
                    count = r[0]["FindImage"].get("count", 0)
                    if count == 1:
                        img_id = r[0]["FindImage"]["entities"][0]["image_id"]
                        self.changed_ids.append(img_id)
                except Exception as e:
                    print(f"Response Handler Error: {r}")
                    print(f"Exception: {e}")
                    raise

        changed_ids = []
        imgids = [1, 2, 3]
        field = "image_type"
        new_labels = ["Silo", "Silo", "Silo"]

        def mock_query(self, request, blobs):
            if "GetStatus" in request[0]:
                return [{"GetStatus": {"status": 0}}], []
            # Returning one pair truncates the first batch but completes the last.
            image_id = request[0]["FindImage"]["constraints"][1][2]
            return [
                {"FindImage": {"status": 0, "count": 1,
                               "entities": [{"image_id": image_id}]}},
                {"UpdateImage": {"status": 0}},
            ], []

        monkeypatch.setattr(Connector, "query", mock_query)

        generator = UpdateAndCheckImageLabel(
            imgids, field, new_labels, changed_ids)
        querier = ParallelQuery(db)
        querier.query(generator, numthreads=1, batchsize=2, stats=False)

        assert changed_ids == [3]
        assert querier.error_counter == 1
        assert querier.get_succeeded_queries() == 1
        assert querier.get_succeeded_commands() == 2

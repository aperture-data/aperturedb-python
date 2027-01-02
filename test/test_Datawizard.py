import logging
import struct

import pytest

from aperturedb.Blobs import Blobs
from aperturedb.BoundingBoxes import BoundingBoxes
from aperturedb.Constraints import Constraints
from aperturedb.Descriptors import Descriptors
from aperturedb.Entities import Entities
from aperturedb.Images import Images
from aperturedb.Query import ObjectType, Query
from aperturedb.Query import generate_add_query
from aperturedb.QueryError import QueryError
from aperturedb.DataModels import ImageDataModel, IdentityDataModel
import random
from typing import List
from enum import Enum

logger = logging.getLogger(__file__)


class TestDataWizardEntities():
    def test_get_persons(self, insert_data_from_csv, db):
        loaded, _ = insert_data_from_csv(in_csv_file="./input/persons.adb.csv")
        all_persons = Entities.retrieve(db,
                                        spec=Query.spec(with_class="Person"))
        assert len(all_persons) == len(loaded)
        too_young = all_persons.filter(lambda p: p["age"] < 18)
        too_old = all_persons.filter(lambda p: p["age"] > 60)
        working_people = all_persons - too_old - too_young

        assert all([p["age"] >= 18 and p["age"] <= 60 for p in working_people])
        ordered = working_people.sort(key=lambda p: p["age"])
        youngest_working_five = ordered[:5]
        eldest_working_five = ordered[-5:]

        assert len(youngest_working_five) == 5
        assert len(eldest_working_five) == 5
        assert youngest_working_five[0]["age"] < eldest_working_five[0]["age"]

    def test_get_persons_constraints(self, retired_persons):
        logger.info(f"Retired persons count = {len(retired_persons)}")
        assert all(p["age"] >= 60 for p in retired_persons)

    def test_get_persons_display(self, retired_persons):
        logger.info(f"Retired persons count = {len(retired_persons)}")
        df = retired_persons.inspect()
        logger.info(f"\n{df}")
        ages = df['age']
        assert ages[ages >= 60].count() == len(df)

    def test_update_properties(self, db, retired_persons):
        risk_factors = [{
            "risk_factor": (p["age"] - 60) // 10
        } for p in retired_persons]
        retired_persons.update_properties(risk_factors)
        df = retired_persons.inspect()
        logger.info(f"\n{df}")
        persons = Entities.retrieve(db,
                                    spec=Query.spec(with_class="Person",
                                                    constraints=Constraints().greaterequal("age", 60)))

        assert len(persons) == len(retired_persons)
        assert all(p["risk_factor"] == (p["age"] - 60) // 10 for p in persons)

    def test_projected_updates_use_the_object_type(self, db, media_csv):
        records = [
            (Images, "Image", "Photos"),
            (Blobs, "Blob", "Files"),
            (Descriptors, "Descriptor", "Features"),
        ]
        db.query([{"Add" + name: {"class": cls, "properties": {"id": i}}}
                  for i, (_, name, cls) in enumerate(records)],
                 [(media_csv / "photo.png").read_bytes(), b"data", struct.pack("2f", 1, 2)])
        assert db.last_query_ok()

        projection = ["id"]
        for i, (wrapper, name, cls) in enumerate(records):
            objects = wrapper.retrieve(
                db, Query.spec(with_class=cls, list=projection))
            assert isinstance(objects, wrapper)
            assert len(objects) == 1 and objects.response[0]["_uniqueid"]
            selected = objects.filter(lambda row: row["id"] == i)
            assert selected.update_properties([{"updated": i}])
            assert db.get_response()[0]["Update" + name]["count"] == 1
            response, _ = db.query([{"Find" + name: {
                "with_class": cls, "results": {"list": ["updated"]}}}])
            assert response[0]["Find" + name]["entities"][0]["updated"] == i
        assert projection == ["id"]

    def test_generic_retrieval_respects_explicit_object_type(self, db):
        db.query([{"AddBlob": {"class": "Files"}}], [b"data"])
        assert db.last_query_ok()
        spec = Query.spec(with_class="Files", list=["id"])
        spec.db_object = ObjectType.BLOB
        files, = Entities.retrieve_entities(db, spec)
        assert isinstance(files, Blobs)
        assert len(files) == 1

    def test_combined_collections_must_share_client_and_type(self):
        client = object()
        people = Entities(client, [{"name": "Sam"}], type="Person")
        assert len(people + people) == 2
        for other in (Entities(object(), [], type="Person"),
                      Entities(client, [], type="Company"), Blobs(client, [])):
            with pytest.raises(ValueError, match="same client and object type"):
                people + other

    def test_property_updates_require_one_match_per_object(self, db):
        db.query([{"AddBlob": {"class": "Files"}}], [b"data"])
        assert db.last_query_ok()
        files = Entities.retrieve(db, Query.spec(with_class="blob:Files"))
        assert len(files) == 1
        with pytest.raises(ValueError, match="one property dictionary"):
            files.update_properties([])
        db.query([{"DeleteBlob": {"with_class": "Files"}}])
        assert db.last_query_ok()
        with pytest.raises(QueryError, match="exactly one object") as caught:
            files.update_properties([{"updated": True}])
        assert caught.value.command == "UpdateBlob"
        assert caught.value.response["count"] == 0

    @pytest.mark.parametrize("form", ["fluent", "nested", "stepwise"])
    def test_linked_projections_follow_each_hop(self, db, form):
        db.query([
            {"AddEntity": {"class": "Start", "_ref": 1}},
            {"AddEntity": {"class": "Middle", "_ref": 2,
                           "connect": {"class": "Step", "ref": 1}}},
            {"AddEntity": {"class": "End", "properties": {"id": 2},
                           "connect": {"class": "Step", "ref": 2}}},
            {"AddEntity": {"class": "End", "properties": {"id": 3},
                           "connect": {"class": "Shortcut", "ref": 1}}},
        ])
        assert db.last_query_ok()
        start = Query.spec(with_class="Start", list=["id"])
        middle = Query.spec(
            with_class="Middle", list=["id"], group_by_src=True)
        end = Query.spec(with_class="End", list=["id"], group_by_src=True)
        if form == "fluent":
            start.connected_to(middle).connected_to(end)
        elif form == "nested":
            start.connected_to(middle.connected_to(end))
        else:
            start.connected_to(middle)
            middle.connected_to(end)
        commands, _ = start.query()
        params = [command["FindEntity"] for command in commands]
        assert [p["_ref"] for p in params] == [1, 2, 3]
        assert [p["is_connected_to"]["ref"] for p in params[1:]] == [1, 2]
        rows = Entities.retrieve(db, start)
        assert [row["id"] for row in rows] == [2]


class TestDataWizardImages:
    def test_get_images(self, insert_data_from_csv, db, media_csv):
        insert_data_from_csv(media_csv / "images.adb.csv")
        images = Images.retrieve(db, Query.spec(with_class="Photos", limit=10))
        assert isinstance(images, Images)
        metadata = images.inspect(use_thumbnails=False)
        assert sorted(metadata["id"]) == list(range(10))


class TestDataWizardBlobs:
    def test_get_blobs(self, insert_data_from_csv, db, media_csv):
        insert_data_from_csv(media_csv / "blobs.adb.csv")
        blobs = Blobs.retrieve(db, Query.spec(with_class="Files", limit=10))
        assert isinstance(blobs, Blobs)
        assert sorted(blobs.inspect()["id"]) == list(range(10))


class TestDataWizardBoundingBoxes:
    def test_get_bounding_boxes(self, insert_data_from_csv, db, media_csv):
        insert_data_from_csv(media_csv / "images.adb.csv")
        insert_data_from_csv(media_csv / "bboxes.adb.csv")
        boxes = BoundingBoxes.retrieve(
            db, Query.spec(with_class="Boxes", limit=10))
        assert isinstance(boxes, BoundingBoxes)
        assert sorted(boxes.inspect()["box_id"]) == list(range(10))


def make_people(count: int, image_path: str) -> List[object]:
    class Side(Enum):
        RIGHT = 1
        LEFT = 2

    class Finger(IdentityDataModel):
        nail_clean: bool = False

    class Hand(ImageDataModel):
        side: Side = None
        thumb: Finger = None
        fingers: List[Finger] = []

    class Person(IdentityDataModel):
        name: str = ""
        hands: List[Hand] = []
        dominant_hand: Hand = None

    def make_hand(side: Side) -> Hand:
        hand = Hand(side=side, url=image_path)
        hand.fingers = [Finger(nail_clean=True) if random.randint(
            0, 1) == 1 else Finger(nail_clean=False) for i in range(5)]
        hand.thumb = hand.fingers[0]
        return hand

    people = []
    for i in range(count):
        person = Person(name=f"adam{i + 1}")
        left_hand = make_hand(Side.LEFT)
        right_hand = make_hand(Side.RIGHT)
        person.hands.extend([left_hand, right_hand])
        person.dominant_hand = person.hands[0]
        people.append(person)
    return people


class TestQueryBuilder():
    def test_appended_chains_respect_explicit_references_and_reject_cycles(self):
        first = Query.spec(with_class="Start")
        second = Query.spec(with_class="Middle")
        third = Query.spec(with_class="End")
        first.connected_to(second.connected_to(third), adj_to=7)
        commands, _ = first.query()
        params = [command["FindEntity"] for command in commands]
        assert [p["_ref"] for p in params] == [1, 7, 8]
        assert params[-1]["is_connected_to"] == {"ref": 7}
        with pytest.raises(ValueError, match="cycle"):
            third.connected_to(first)

    def test_all_info_preserved(self, media_csv):
        # this will create 10 people entities.
        # Each person will have 2 hands (+1 connection via dominant hand)
        # Each hand will have 10 fingers (+2 connections via thumb)
        # Everything will be interconnected.
        # Nodes per person = 1 + 3 + 12 = 16 (The commands will be generated with if not found)
        # Connections per person = 3 for hand 12 for fingers
        # Commands = 16 + 15 = 31
        people = make_people(10, str(media_csv / "photo.png"))
        total_commands = []
        total_blobs = []
        for person in people:
            q, b, current_ref = generate_add_query(person)
            total_commands += q
            total_blobs += b
            # 16 entities have been inserted and referenced
            assert current_ref == 16

        assert len(total_commands) == 310
        assert len(total_blobs) == 20
        assert len(
            list(filter(lambda cmd: "AddConnection" in cmd, total_commands))) == 150
        assert len(
            list(filter(lambda cmd: "AddEntity" in cmd, total_commands))) == 130
        assert len(
            list(filter(lambda cmd: "AddImage" in cmd, total_commands))) == 20
        assert len(
            list(filter(lambda cmd: "FindImage" in cmd, total_commands))) == 10

    def test_get_query_cmd_dict(self):
        from aperturedb.Query import QueryBuilder
        assert QueryBuilder.get_query_cmd(
            {"AddImage": {"properties": {"id": 1}}}) == "AddImage"

    def test_get_query_cmd_list_with_constraints(self):
        from aperturedb.Query import QueryBuilder
        assert QueryBuilder.get_query_cmd(
            [{"apply": True}, {"FindImage": {}}]) == "FindImage"

    def test_get_query_cmd_empty_dict(self):
        from aperturedb.Query import QueryBuilder
        import pytest
        with pytest.raises(ValueError, match="Command dict must have exactly 1 key"):
            QueryBuilder.get_query_cmd({})

    def test_get_query_cmd_empty_list(self):
        from aperturedb.Query import QueryBuilder
        import pytest
        with pytest.raises(ValueError, match="Cannot extract command"):
            QueryBuilder.get_query_cmd([])

    def test_get_query_cmd_list_empty_second_dict(self):
        from aperturedb.Query import QueryBuilder
        import pytest
        with pytest.raises(ValueError, match="Command dict in query list must have exactly 1 key"):
            QueryBuilder.get_query_cmd(
                [{"results": {1: {"AddImage": ["==", 0]}}}, {}])

    def test_get_query_cmd_invalid_structure(self):
        from aperturedb.Query import QueryBuilder
        import pytest
        with pytest.raises(ValueError, match="Cannot extract command"):
            QueryBuilder.get_query_cmd("invalid")

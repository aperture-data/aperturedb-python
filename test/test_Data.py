import pytest
import pandas as pd
import os.path as osp
from aperturedb.BlobDataCSV import BlobDataCSV
from aperturedb.EntityDataCSV import EntityDataCSV
from aperturedb.EntityUpdateDataCSV import SingleEntityUpdateDataCSV
from aperturedb.ImageDataCSV import ImageForceNewestDataCSV
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuerySet import ParallelQuerySet
from aperturedb.Query import Query
from aperturedb.Entities import Entities
from aperturedb.Constraints import Constraints
from aperturedb.Images import Images
from aperturedb.Utils import Utils

import logging
logger = logging.getLogger(__name__)


@pytest.mark.slow
class TestEntityLoader():
    def assertEqual(self, expected, actual):
        if expected != actual:
            raise AssertionError(
                "Expected {}, got {}".format(expected, actual))

    def assertTrue(self, condition):
        if not condition:
            raise AssertionError("Condition not true")

    def test_Loader(self, utils: Utils, insert_data_from_csv):
        classes = ["_Image", "_Descriptor", "Person", "_BoundingBox"]
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())

        results = [utils.create_entity_index(
            e, "id") for e in classes]
        self.assertTrue(all(results))

        # Insert Person Nodes
        data, _ = insert_data_from_csv("./input/persons.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))

        # Insert Images
        data, _ = insert_data_from_csv(in_csv_file = "./input/images.adb.csv")
        self.assertEqual(len(data), utils.count_images())

        # Insert Connections
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/connections-persons-images.adb.csv")
        self.assertEqual(
            len(data), utils.count_connections("has_image"))

        # Insert BBoxes
        data, _ = insert_data_from_csv(in_csv_file="./input/bboxes.adb.csv")
        self.assertEqual(len(data), utils.count_bboxes())

    def test_LoaderDescriptorsImages(self, utils, insert_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())

        # Insert Images, images may be there already, and that case should
        # be handled correctly by contraints
        data, _ = insert_data_from_csv(in_csv_file = "./input/images.adb.csv")
        self.assertEqual(len(data), utils.count_images())

        # Insert DescriptorsSet
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/descriptorset.adb.csv")
        self.assertEqual(len(data), utils.count_entities("_DescriptorSet"))

        # Insert Descriptors

        sets = ["setA", "setB"]

        total_descriptors = 0
        for setname in sets:
            data, _ = insert_data_from_csv(
                in_csv_file = "./input/" + setname + ".adb.csv")

            total_descriptors += len(data)
            self.assertEqual(total_descriptors,
                             utils.count_entities("_Descriptor"))

    def test_BlobLoader(self, db, tmp_path):
        first = b"\x00first\xff"
        second = b"\x00second\xff"
        (tmp_path / "first.blob").write_bytes(first)
        (tmp_path / "second.blob").write_bytes(second)
        csv = tmp_path / "blobs.csv"
        csv.write_text("filename,license\nfirst.blob,1\nsecond.blob,2\n")

        rows = BlobDataCSV(str(csv), class_name="LoaderBlob",
                           blobs_relative_to_csv=True)
        loader = ParallelLoader(db)
        loader.ingest(rows, batchsize=2, numthreads=1, stats=False)
        assert loader.error_counter == 0

        response, blobs = db.query([{"FindBlob": {
            "blobs": True, "results": {"list": ["license"]}
        }}])
        result = response[0]["FindBlob"]
        assert result["status"] == 0, response
        assert len(result["entities"]) == len(blobs) == 2
        payloads = {row["license"]: blobs[row["_blob_index"]]
                    for row in result["entities"]}
        assert payloads == {1: first, 2: second}

    def test_conditional_add(self, utils, insert_data_from_csv):
        logger.debug(f"Cleaning existing data")
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        # insert one of the images from image csv, for bboxes to refer to.
        images, _ = insert_data_from_csv(
            in_csv_file="./input/images.adb.csv", rec_count=1)
        self.assertEqual(len(images), 1)

        # Insert BBoxes with repeated entries.
        # There is just one unique entry in the input csv.
        logger.debug(f"Inserting bounding box data")
        boxes, _ = insert_data_from_csv(
            in_csv_file="./input/bboxes-constraints.adb.csv")
        self.assertEqual(3, len(boxes))
        self.assertEqual(1, utils.count_bboxes())

    def test_updateif_preserves_identity(self, db, tmp_path):
        db.query([{"AddEntity": {"class": "Edition", "properties": {
            "isbn": 77, "edition": edition, "label": "original"}}}
            for edition in (2, 3, 4)])
        assert db.last_query_ok()
        path = tmp_path / "editions.csv"
        path.write_text("EntityClass,isbn,edition,label,constraint_isbn,"
                        "constraint_edition,updateif_<edition,updateif_!label\n"
                        "Edition,77,3,changed,77,3,4,changed\n")
        rows = SingleEntityUpdateDataCSV("Edition", str(path))
        loader = ParallelQuerySet(db)
        loader.query(rows, batchsize=1, numthreads=1)
        assert loader.error_counter == 0
        result, _ = db.query([{"FindEntity": {
            "with_class": "Edition", "sort": "edition",
            "results": {"list": ["edition", "label"]}}}])
        assert db.last_query_ok()
        editions = result[0]["FindEntity"]["entities"]
        assert [(row["edition"], row["label"]) for row in editions] == [
            (2, "original"), (3, "changed"), (4, "original")]

    def test_date_identity_reingestion(self, db, utils, tmp_path):
        path = tmp_path / "books.csv"
        path.write_text("EntityClass,date:published,constraint_date:published\n"
                        "Book,2026-10-23,2026-10-23\n")
        rows = EntityDataCSV(str(path))
        loader = ParallelLoader(db)
        for existing in (0, 1):
            loader.ingest(rows, batchsize=1, numthreads=1)
            assert loader.error_counter == 0
            assert loader.get_objects_existed() == existing
        assert utils.count_entities("Book") == 1

    def test_conditional_blob_replacement(self, db, tmp_path):
        from io import BytesIO
        from PIL import Image

        path = tmp_path / "images.csv"
        identities = []
        for version, side, expected_version, expected_side in [
                (2, 20, 2, 20),  # Insert.
                (1, 32, 2, 20),  # Stale version with different content.
                (3, 48, 3, 48),  # New version with different content.
                (4, 48, 4, 48)]:  # New metadata, same content.
            Image.new("RGB", (side, side), "red").save(tmp_path / "image.png")
            path.write_text("filename,id,version_id,constraint_id,updateif_<version_id,"
                            "gen_blobsha1_sha,updateif_blobsha1_sha\n"
                            f"image.png,7,{version},7,{version},,\n")
            rows = ImageForceNewestDataCSV(
                str(path), class_name="Photos", blobs_relative_to_csv=True)
            loader = ParallelQuerySet(db)
            loader.query(rows, batchsize=1, numthreads=1)
            assert loader.error_counter == 0
            result, images = db.query([{"FindImage": {
                "with_class": "Photos", "blobs": True,
                "results": {"list": ["version_id", "_uniqueid"]}}}])
            assert db.last_query_ok()
            entity, = result[0]["FindImage"]["entities"]
            identities.append(entity["_uniqueid"])
            assert entity["version_id"] == expected_version
            image, = images
            with Image.open(BytesIO(image)) as stored:
                assert stored.size == (expected_side, expected_side)
        original, stale, replaced, metadata = identities
        assert original == stale
        assert replaced != original
        assert metadata == replaced

    def test_updateif_fails(self, db, utils, modify_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        # verifies loading with empty database.
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))
        # verifies updateif will not update if criteria doesn't pass.
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update-oldversion.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))
        all_persons = Entities.retrieve(db,
                                        spec=Query.spec(with_class="Person"))
        # if updated, age will be above 200.
        self.assertEqual(
            len(list(filter(lambda p: p['version_id'] == 2, all_persons))), 0)
        self.assertEqual(
            len(list(filter(lambda p: p['age'] >= 200, all_persons))), 0)

    def test_updateif_passes(self, db, utils, modify_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update-newversion.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))
        all_persons = Entities.retrieve(db,
                                        spec=Query.spec(with_class="Person"))
        # if updated, age will be above 200.
        self.assertEqual(
            len(list(filter(lambda p: p['version_id'] == 2, all_persons))), len(update_data))
        self.assertEqual(
            len(list(filter(lambda p: p['age'] >= 200, all_persons))), len(update_data))

    # Test updating with conditional for > and only some records being updated
    def test_updateif_partial_age(self, db, utils, modify_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update.adb.csv")
        self.assertEqual(len(data), utils.count_entities("Person"))

        all_persons = Entities.retrieve(db,
                                        spec=Query.spec(with_class="Person"))
        previous_old_age = len(
            list(filter(lambda p: p['age'] > 30, all_persons)))
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/persons-update-olderage.adb.csv")
        all_persons = Entities.retrieve(db,
                                        spec=Query.spec(with_class="Person"))
        # 200 should be addded to all that were above 30, so both should match.
        new_old_age = len(list(filter(lambda p: p['age'] > 200, all_persons)))
        self.assertEqual(previous_old_age, new_old_age)

    # ensure blob adding works.
    def test_updateif_add_image(self, db, utils, modify_data_from_csv):
        # load images
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_updateif_baseload.adb.csv")
        self.assertEqual(len(data), utils.count_images())
        # load images with partial existance
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_updateif_mixednew.adb.csv")
        self.assertEqual(len(update_data), utils.count_images())

    def get_first_image_size(self, file):
        size = 0
        df = pd.read_csv(file)
        csv_dir = osp.dirname(file)
        with open(osp.join(csv_dir, df.loc[0, 'filename']), "rb") as f:
            data = f.read()
            size = len(data)
        return size
    # Test that images are immutable.

    def test_updateif_image_immutable(self, db, utils, modify_data_from_csv):
        # load images

        big_img_size = self.get_first_image_size(
            "./input/images_updateif_fail_updates.adb.csv")

        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_updateif_fail_baseload.adb.csv")
        self.assertEqual(len(data), utils.count_images())
        # load images with partial existance
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_updateif_fail_updates.adb.csv")
        # images in the second csv are much bigger than from the first.

        images = Images.retrieve(db,
                                 spec=Query.spec(constraints=Constraints().greaterequal("version_id", 2)))
        images.search()
        # all db images must be less than half the size of a larger changed image.
        # filter will include any larger, we expect 0.
        self.assertEqual(0, len(list(
            filter(lambda imglen: imglen > big_img_size / 2, [len(images.get_image_by_index(
                db_img_id)) for db_img_id in range(len(images.images_ids))])
        )))
        # all images were updated - images with version_id >= 2 is all images in db.
        self.assertEqual(len(images), utils.count_images())
        return

    # ensure ImageForceNewestCSV can create images and then only create the additional ones in mixednew.
    def test_imageforce_load_base(self, db, utils, modify_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_baseload.adb.csv")
        self.assertEqual(len(data), utils.count_images())
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_mixednew.adb.csv")
        self.assertEqual(len(update_data), utils.count_images())

    # ensure ImageForceNewestCSV does not update images when not given a way to see if an image has changed.

    def test_imageforce_load_nonupdate(self, db, utils, modify_data_from_csv):
        big_img_size = self.get_first_image_size(
            "./input/images_updateif_fail_updates.adb.csv")
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_fail_base.adb.csv")
        self.assertEqual(len(data), utils.count_images())
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_fail_updates.adb.csv")
        images = Images.retrieve(db,
                                 spec=Query.spec(constraints=Constraints().greaterequal("version_id", 2)))
        images.search()
        # all db images must be less than half the size of a larger changed image.
        # filter will include any larger, we expect 0.
        self.assertEqual(0, len(list(
            filter(lambda imglen: imglen > big_img_size / 2, [len(images.get_image_by_index(
                db_img_id)) for db_img_id in range(len(images.images_ids))])
        )))
        # all images were updated
        self.assertEqual(len(images), utils.count_images())

    def test_imageforce_update(self, db, utils, modify_data_from_csv):
        big_img_size = self.get_first_image_size(
            "./input/images_updateif_fail_updates.adb.csv")
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_blob_baseload.adb.csv")
        self.assertEqual(len(data), utils.count_images())
        update_data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_forceupdate_updates.adb.csv")
        images = Images.retrieve(db,
                                 spec=Query.spec(constraints=Constraints().greaterequal("version_id", 2)))
        images.search()
        # all images were updated
        self.assertEqual(len(update_data), len(list(
            filter(lambda imglen: imglen > big_img_size / 2, [len(images.get_image_by_index(
                db_img_id)) for db_img_id in range(len(images.images_ids))])
        )))
        self.assertEqual(len(images), utils.count_images())

    def test_image_sparse(self, db, utils, modify_data_from_csv):
        self.assertTrue(utils.remove_all_indexes())
        self.assertTrue(utils.remove_all_objects())
        data, _ = modify_data_from_csv(
            in_csv_file = "./input/images_sparseload_base.adb.csv")

        self.assertEqual(len(data), utils.count_images())
        fulldata, _ = modify_data_from_csv(
            in_csv_file = "./input/images_sparseload_full.adb.csv")
        self.assertEqual(len(data) * 2, utils.count_images())


@pytest.mark.external_network
@pytest.mark.remote_credentials
class TestURILoader():
    def assertEqual(self, expected, actual):
        if expected != actual:
            raise AssertionError(
                "Expected {}, got {}".format(expected, actual))

    def test_S3ImageLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/s3_images.adb.csv")
        self.assertEqual(len(data), utils.count_images())

    def test_HttpImageLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/http_images.adb.csv")
        self.assertEqual(len(data), utils.count_images())

    def test_GSImageLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/gs_images.adb.csv")
        self.assertEqual(len(data), utils.count_images())

    def test_S3VideoLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/s3_videos.adb.csv")
        self.assertEqual(len(data), utils.count_entities("_Video"))

    def test_HttpVideoLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/http_videos.adb.csv")
        self.assertEqual(len(data), utils.count_entities("_Video"))

    def test_GSVideoLoader(self, utils, insert_data_from_csv):
        self.assertEqual(utils.remove_all_indexes(), True)
        self.assertEqual(utils.remove_all_objects(), True)
        data, _ = insert_data_from_csv(
            in_csv_file = "./input/gs_videos.adb.csv")
        self.assertEqual(len(data), utils.count_entities("_Video"))

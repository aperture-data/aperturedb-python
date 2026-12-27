from functools import partial
from pathlib import Path

import pytest
from aperturedb.Connector import Connector
from aperturedb.ConnectorRest import ConnectorRest
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuerySet import ParallelQuerySet
from aperturedb.BlobDataCSV import BlobDataCSV
from aperturedb.EntityDataCSV import EntityDataCSV
from aperturedb.EntityUpdateDataCSV import SingleEntityUpdateDataCSV
from aperturedb.ConnectionDataCSV import ConnectionDataCSV
from aperturedb.DescriptorSetDataCSV import DescriptorSetDataCSV
from aperturedb.DescriptorDataCSV import DescriptorDataCSV
from aperturedb.ImageDataCSV import ImageDataCSV, ImageUpdateDataCSV, ImageForceNewestDataCSV, ImageSparseAddDataCSV
from aperturedb.BBoxDataCSV import BBoxDataCSV
from aperturedb.VideoDataCSV import VideoDataCSV
from aperturedb.Constraints import Constraints
from aperturedb.Entities import Entities
from aperturedb.Query import Query
from aperturedb.Utils import Utils

import dbinfo

# These are test fixtures and can be used in any
# pytest tests as function parameters with same names.


def pytest_generate_tests(metafunc):
    if "db" in metafunc.fixturenames:
        metafunc.parametrize("db", [
            pytest.param(
                {"db": Connector(
                    host=dbinfo.DB_TCP_HOST,
                    port=dbinfo.DB_TCP_PORT,
                    user=dbinfo.DB_USER,
                    password=dbinfo.DB_PASSWORD,
                    use_ssl=True,
                    ca_cert=dbinfo.CA_CERT,
                    verify_hostname=dbinfo.VERIFY_HOSTNAME,
                    retry_max_attempts=3,
                    retry_interval_seconds=0)},
                marks=pytest.mark.tcp),
            pytest.param(
                {"db": ConnectorRest(
                    host=dbinfo.DB_REST_HOST,
                    port=dbinfo.DB_REST_PORT,
                    user=dbinfo.DB_USER,
                    password=dbinfo.DB_PASSWORD,
                    ca_cert=dbinfo.CA_CERT,
                    verify_hostname=dbinfo.VERIFY_HOSTNAME,
                    use_ssl=True)},
                marks=pytest.mark.http)
        ], indirect=True, ids=["TCP", "HTTP"])
    if all(func in metafunc.fixturenames for func in ["insert_data_from_csv", "modify_data_from_csv"]) and \
            metafunc.module.__name__ in ["test.test_Data"]:
        metafunc.parametrize("insert_data_from_csv,modify_data_from_csv", [
                             pytest.param(
                                 [True, True], marks=pytest.mark.dask),
                             pytest.param([False, False])],
                             indirect=True, ids=["with_dask", "without_dask"])
    elif "insert_data_from_csv" in metafunc.fixturenames and metafunc.module.__name__ in \
            ["test.test_Data"]:
        metafunc.parametrize("insert_data_from_csv", [
                             pytest.param(True, marks=pytest.mark.dask),
                             pytest.param(False)],
                             indirect=True, ids=["with_dask", "without_dask"])
    elif "modify_data_from_csv" in metafunc.fixturenames and metafunc.module.__name__ in \
            ["test.test_Data"]:
        metafunc.parametrize("modify_data_from_csv", [
                             pytest.param(True, marks=pytest.mark.dask),
                             pytest.param(False)],
                             indirect=True, ids=["with_dask", "without_dask"])


@pytest.fixture()
def db(request):
    db = request.param['db']
    utils = Utils(db)
    assert utils.remove_all_objects()
    return db


def check_response_regressions(queries, input_blobs, responses, output_blobs, input_index):
    assert len(responses) == len(queries)
    assert not output_blobs
    assert all("blobs_start" not in next(iter(entry.values()))
               for entry in responses)
    assert type(input_index) is int and input_index >= 0


@pytest.fixture
def media_csv(tmp_path):
    from PIL import Image

    Image.new("RGB", (12, 8), "blue").save(tmp_path / "photo.png")
    (tmp_path / "file.bin").write_bytes(b"\x00file\xff")
    for name, filename in (("images", "photo.png"), ("blobs", "file.bin")):
        (tmp_path / f"{name}.adb.csv").write_text(
            "filename,id,constraint_id\n" +
            "".join(f"{filename},{i},{i}\n" for i in range(10)))
    (tmp_path / "bboxes.adb.csv").write_text(
        "id,x_pos,y_pos,width,height,box_id\n" +
        "".join(f"{i},0,0,6,4,{i}\n" for i in range(10)))
    return tmp_path


@pytest.fixture()
def insert_data_from_csv(db, request):
    """Load a test CSV using its application classes and verify the indexes."""
    images = partial(ImageDataCSV, class_name="Photos")
    boxes = partial(BBoxDataCSV, class_name="Boxes", image_class="Photos")
    videos = partial(VideoDataCSV, class_name="Videos")
    readers = {
        "persons.adb.csv": EntityDataCSV,
        "images.adb.csv": images,
        "connections-persons-images.adb.csv": ConnectionDataCSV,
        "bboxes.adb.csv": boxes,
        "blobs.adb.csv": partial(BlobDataCSV, class_name="Files"),
        "descriptorset.adb.csv": DescriptorSetDataCSV,
        "setA.adb.csv": DescriptorDataCSV,
        "setB.adb.csv": DescriptorDataCSV,
        "s3_images.adb.csv": images,
        "http_images.adb.csv": images,
        "bboxes-constraints.adb.csv": boxes,
        "gs_images.adb.csv": images,
        "images_to_modify.adb.csv": images,
        "persons-exist-base.adb.csv": EntityDataCSV,
        "persons-some-exist.adb.csv": EntityDataCSV,
        "http_videos.adb.csv": videos,
        "s3_videos.adb.csv": videos,
        "gs_videos.adb.csv": videos,
    }

    def insert_data_from_csv(in_csv_file, rec_count=-1, expected_error_count=0,
                             loader_result_lambda=None, error_handler=None):
        name = Path(in_csv_file).name
        use_dask = getattr(request, "param", False)
        if 0 < rec_count < 80 or "descriptorset" in name:
            use_dask = False
        data = readers[name](str(in_csv_file), use_dask=use_dask,
                             blobs_relative_to_csv=True, strict_response_validation=True)
        data.response_handler = check_response_regressions
        data.error_handler = error_handler

        if rec_count != -1:
            data = data[:rec_count]

        loader = ParallelLoader(db)
        loader.ingest(data, batchsize=503, numthreads=4, stats=True)

        for selector, props in data.get_indices().get("entity", {}).items():
            if not props:
                continue
            indexes = loader.utils.get_indexes(
                "entity", selector, kind="ordered")
            active = {i["property"] for i in indexes if not i.get("disabled")}
            assert set(props) <= active, (selector, props, active)
        assert (loader.error_counter > 0) == (expected_error_count > 0)
        assert len(data) - \
            loader.get_succeeded_queries() == expected_error_count
        if loader_result_lambda is not None:
            loader_result_lambda(loader, data)

        # Keep the loader's Dask client alive for lazy computations.
        return data, loader

    return insert_data_from_csv


class UpdatePersonEntityDataCSV(SingleEntityUpdateDataCSV):
    def __init__(self, filename, **kwargs):
        super().__init__("Person", filename, **kwargs)


@pytest.fixture()
def modify_data_from_csv(db, request):
    def modify_data_from_csv(in_csv_file, rec_count=-1):
        if rec_count > 0 and rec_count < 80:
            request.param = False
            print("Not enough records to test parallel loader. Using serial loader.")
        file_data_pair = {
            "./input/persons-update.adb.csv": UpdatePersonEntityDataCSV,
            "./input/persons-update-oldversion.adb.csv": UpdatePersonEntityDataCSV,
            "./input/persons-update-newversion.adb.csv": UpdatePersonEntityDataCSV,
            "./input/persons-update-olderage.adb.csv": UpdatePersonEntityDataCSV,
            "./input/images_updateif_baseload.adb.csv": ImageUpdateDataCSV,
            "./input/images_updateif_mixednew.adb.csv": ImageUpdateDataCSV,
            "./input/images_updateif_fail_baseload.adb.csv": ImageUpdateDataCSV,
            "./input/images_updateif_fail_updates.adb.csv": ImageUpdateDataCSV,
            "./input/images_forceupdate_baseload.adb.csv": ImageForceNewestDataCSV,
            "./input/images_forceupdate_mixednew.adb.csv": ImageForceNewestDataCSV,
            "./input/images_forceupdate_fail_base.adb.csv": ImageForceNewestDataCSV,
            "./input/images_forceupdate_fail_updates.adb.csv": ImageForceNewestDataCSV,
            "./input/images_forceupdate_blob_baseload.adb.csv": ImageForceNewestDataCSV,
            "./input/images_forceupdate_updates.adb.csv": ImageForceNewestDataCSV,
            "./input/images_sparseload_base.adb.csv": ImageSparseAddDataCSV,
            "./input/images_sparseload_full.adb.csv": ImageSparseAddDataCSV
        }
        use_dask = False
        if hasattr(request, "param"):
            use_dask = request.param
        data = file_data_pair[in_csv_file](
            in_csv_file, use_dask=use_dask, blobs_relative_to_csv=True)
        if rec_count != -1:
            data = data[:rec_count]

        loader = ParallelQuerySet(db)
        loader.query(data, batchsize=99,
                     numthreads=1,
                     stats=True,
                     )
        assert loader.error_counter == 0
        return data, loader

    return modify_data_from_csv


@pytest.fixture()
def utils(db):
    return Utils(db)


@pytest.fixture()
def images(insert_data_from_csv):
    return insert_data_from_csv("./input/images.adb.csv")


@pytest.fixture
def dataset_image_count(db):
    import cv2
    import numpy as np

    encoded, png = cv2.imencode(".png", np.zeros((8, 12, 3), dtype=np.uint8))
    assert encoded
    commands = [{"AddImage": {"class": "DatasetImage", "format": "png",
                              "properties": {"age": label, "license": label}}}
                for label in range(12)]
    response, _ = db.query(commands, [png.tobytes()] * len(commands))
    assert len(response) == len(commands)
    assert all(item["AddImage"]["status"] == 0 for item in response), response
    return len(commands)


@pytest.fixture
def dataset_blob_labels(db):
    labels = {b"first blob": 1, b"second blob": 2}
    commands = [{"AddBlob": {"class": "DatasetBlob", "properties": {"license": label}}}
                for label in labels.values()]
    response, _ = db.query(commands, list(labels))
    assert len(response) == len(commands)
    assert all(item["AddBlob"]["status"] == 0 for item in response), response
    return labels


@pytest.fixture()
def retired_persons(db, insert_data_from_csv, utils):
    utils.remove_entities(class_name="Person")
    loaded = insert_data_from_csv("./input/persons.adb.csv")
    constraints = Constraints()
    constraints.greaterequal("age", 60)
    retired_persons = Entities.retrieve(
        db, spec=Query.spec(
            with_class="Person", constraints=constraints))
    return retired_persons


@pytest.fixture()
def config():
    config = {
        "first": {
            "host": "localhost",
            "port": 55555,
            "username": "admin",
            "password": "admin",
            "name": "first",
            "use_ssl": True,
            "use_rest": False
        },
        "active": "first"
    }
    return config

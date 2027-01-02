"""Offline checks for building entity ingestion batches."""
import pandas as pd
import pytest

from aperturedb.EntityDataCSV import EntityDataCSV
from aperturedb.EntityUpdateDataCSV import SingleEntityUpdateDataCSV
from aperturedb.ImageDataCSV import (
    ImageForceNewestDataCSV, ImageSparseAddDataCSV, ImageUpdateDataCSV,
)


def test_entity_batch_matches_scalar_commands():
    frame = pd.DataFrame({
        "EntityClass": ["Person", "Book", "Person"] * 6,
        "constraint_id": range(1, 19),
        "display name": ["Ada", float("nan"), None] * 6,
        "date:published": ["2020-01-01", None, "2021-02-03"] * 6,
        "constraint_date:published": ["2020-01-01", "$value", "2021-02-03"] * 6,
    }, index=pd.RangeIndex(10, 28), dtype=object)
    data = EntityDataCSV(None, df=frame, strict_response_validation=True)
    expected = [data[i] for i in range(len(data))]
    assert expected[1] == ([{"AddEntity": {
        "class": "Book",
        "properties": {"published": {"_date": None}},
        "if_not_found": ["all", ["$id", "==", 2], ["$published", "==", {"to_date": "$$value"}]],
    }}], [])
    for start, stop in [(0, 16), (16, 18), (1, 1)]:
        batch = data[start:stop]
        assert list(batch) == expected[start:stop]
        assert batch.strict_response_validation


def test_entity_batch_reads_current_rows_in_one_pass(monkeypatch):
    data = EntityDataCSV(None, df=pd.DataFrame({
        "EntityClass": ["Record"] * 24, "constraint_id": range(24),
        "name": [f"Record {i}" for i in range(24)]}))
    batches = []
    itertuples = pd.DataFrame.itertuples

    def record_batch(frame, *args, **kwargs):
        batches.append(list(frame.index))
        return itertuples(frame, *args, **kwargs)

    monkeypatch.setattr(pd.DataFrame, "itertuples", record_batch)
    first = data[:16]
    data.df.loc[8, "name"] = "updated"
    assert list(data[8:24]) == [data[i] for i in range(8, 24)]
    assert first[8][0][0]["AddEntity"]["properties"] == {"name": "Record 8"}
    assert list(data[:2]) == [data[0], data[1]]
    assert batches == [list(range(16)), list(range(8, 24))]


def test_entity_batch_preserves_nullable_property_error():
    data = EntityDataCSV(None, df=pd.DataFrame({
        "EntityClass": ["Record"] * 16,
        "value": pd.array(list(range(15)) + [pd.NA], dtype="Int64")}))
    with pytest.raises(TypeError, match="boolean value of NA is ambiguous"):
        data[:]


def test_entity_batch_preserves_subclass_row_builder():
    class CustomEntityDataCSV(EntityDataCSV):
        def getitem(self, idx):
            commands, blobs = super().getitem(idx)
            commands[0]["AddEntity"]["properties"] = {"position": idx}
            return commands, blobs

    data = CustomEntityDataCSV(None, df=pd.DataFrame({
        "EntityClass": ["Record"] * 17}))
    assert list(data[1:17]) == [data[i] for i in range(1, 17)]


def test_entity_batch_preserves_noncontiguous_row_selection():
    data = EntityDataCSV(None, df=pd.DataFrame({
        "EntityClass": ["Record"] * 32, "id": range(32)},
        index=pd.RangeIndex(5, 69, 2)))
    assert list(data[0:32:2]) == [data[i] for i in range(0, 32, 2)]
    with pytest.raises(KeyError):
        data[:16]


def test_conditional_update_keeps_all_comparisons_and_date_types():
    frame = pd.DataFrame({
        "EntityClass": ["Book"], "title": ["Revised"],
        "constraint_date:published": ["2025-06-10"],
        "updateif_<date:published": ["2025-12-10"],
        "updateif_>date:published": ["2025-02-10"],
        "updateif_!title": ["$draft"], "updateif_status": ["public"],
    })
    rows = SingleEntityUpdateDataCSV("Book", None, df=frame)
    add, (_, update) = rows[0][0][0]
    selected = ["$published", "==", {"to_date": "2025-06-10"}]
    assert add["AddEntity"]["if_not_found"] == selected
    assert update["UpdateEntity"] == {
        "with_class": "Book",
        "properties": {"title": "Revised"},
        "constraints": ["all", selected,
                        ["$published", "<", {"to_date": "2025-12-10"}],
                        ["$published", ">", {"to_date": "2025-02-10"}],
                        ["$title", "!=", "$$draft"], ["$status", "==", "public"]]
    }


@pytest.mark.parametrize("key", ["updateif<_version", "updateif_!", "updateif_<=version"])
def test_malformed_update_guard_is_rejected_before_ingestion(key):
    frame = pd.DataFrame({"EntityClass": ["Product"], "constraint_id": [7],
                          "updateif_status": ["public"], key: [4]})
    with pytest.raises(ValueError, match="Invalid update column"):
        SingleEntityUpdateDataCSV("Product", None, df=frame)


def test_blob_replacement_requires_a_stored_comparison_value(tmp_path):
    path = tmp_path / "images.csv"
    path.write_text("filename,id,constraint_id,gen_blobsize_sha,updateif_blobsha1_sha\n"
                    "photo.jpg,7,7,,\n")
    with pytest.raises(ValueError, match="requires gen_blobsha1_sha"):
        ImageForceNewestDataCSV(str(path), class_name="Photos")


def test_blob_replacement_respects_identity_and_ordinary_guards(tmp_path):
    (tmp_path / "photo.jpg").write_bytes(b"photo")
    csv = tmp_path / "images.csv"
    csv.write_text("filename,id,version_id,constraint_id,constraint_size,"
                   "updateif_!version_id,gen_blobsize_size,updateif_blobsize_size\n"
                   "photo.jpg,7,3,7,4,3,,\n")
    rows = ImageForceNewestDataCSV(
        str(csv), check_image=False, class_name="Photos", blobs_relative_to_csv=True)
    add, (_, update), (_, (delete, replacement)) = rows[0][0][0]
    identity = ["all", ["$id", "==", 7], ["$size", "==", 4]]
    assert add["AddImage"]["if_not_found"] == identity
    assert add["AddImage"]["properties"]["size"] == 5
    assert replacement == add
    assert update["UpdateImage"]["constraints"] == [
        *identity, ["$size", "==", 5], ["$version_id", "!=", 3]]
    assert delete["DeleteImage"]["constraints"] == [
        *identity, ["$version_id", "!=", 3]]


@pytest.mark.parametrize("reader,add_stage", [
    (ImageUpdateDataCSV, 0), (ImageForceNewestDataCSV, 0), (ImageSparseAddDataCSV, 1)])
@pytest.mark.parametrize("relative", [False, True])
def test_conditional_image_matches_sliced_row_and_directory(
        tmp_path, monkeypatch, reader, add_stage, relative):
    monkeypatch.chdir(tmp_path)
    folder = tmp_path / "data"
    folder.mkdir()
    for directory, content in [(folder, b"CSV"), (tmp_path, b"working")]:
        (directory / "first.png").write_bytes(b"wrong row")
        (directory / "second.png").write_bytes(content)
    frame = pd.DataFrame({
        "filename": ["first.png", "second.png"],
        "id": [7, 8], "constraint_id": [7, 8],
    }, index=pd.RangeIndex(1, 3))
    if reader is not ImageSparseAddDataCSV:
        frame["updateif_!id"] = 1
    rows = reader(str(folder / "images.csv"), df=frame, check_image=False,
                  class_name="Photos", blobs_relative_to_csv=relative)
    (commands,), (blobs,) = rows[1]
    add = commands[0] if add_stage == 0 else commands[1][1]
    assert add["AddImage"]["properties"]["id"] == 8
    assert blobs[add_stage] == [b"CSV" if relative else b"working"]


@pytest.mark.parametrize("reader", [ImageUpdateDataCSV, ImageForceNewestDataCSV, ImageSparseAddDataCSV])
def test_conditional_image_preserves_url(tmp_path, monkeypatch, reader):
    url = "https://example.com/photo.png?size=100"
    frame = pd.DataFrame({"url": [url], "id": [7], "constraint_id": [7]})
    if reader is not ImageSparseAddDataCSV:
        frame["updateif_!id"] = 1
    rows = reader(str(tmp_path / "images.csv"), df=frame,
                  class_name="Photos", blobs_relative_to_csv=True)
    seen = []

    def load(source, validator):
        seen.append(source)
        return True, b"photo"

    monkeypatch.setattr(rows.sources, "load_from_http_url", load)
    rows[0]
    assert seen == [url]

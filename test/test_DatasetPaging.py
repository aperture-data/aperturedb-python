from unittest.mock import MagicMock, patch

import pytest

from aperturedb._dataset_paging import DatasetPaging
from aperturedb.TensorFlowDataset import ApertureDBTensorFlowDataset


def client():
    result = MagicMock()
    result.clone.return_value = result
    result.last_query_ok.return_value = True
    return result


def test_count_and_pages_preserve_the_requested_window():
    original = [{"FindBlob": {"with_class": "Data", "offset": 3, "limit": 5,
                              "results": {"list": ["label"]}, "blobs": True}}]
    paging = DatasetPaging(original, 0, "FindBlob", 2)
    count = paging.count_query()[0]["FindBlob"]
    assert "offset" not in count and "limit" not in count and "batch" not in count
    assert count["results"] == {"count": True} and count["blobs"] is False
    assert paging.total({"count": 20}) == 5
    paging.page(2, 5)
    assert original[0]["FindBlob"]["offset"] == 7
    assert original[0]["FindBlob"]["limit"] == 1
    assert original[0]["FindBlob"]["results"] == {"list": ["label"]}
    sample = paging.sample_query()[0]["FindBlob"]
    assert sample["offset"] == 3 and sample["limit"] == 1
    assert sample["blobs"] is False and "batch" not in sample


def test_offset_past_end_is_empty():
    paging = DatasetPaging([{"FindBlob": {"offset": 8}}], 0, "FindBlob", 2)
    assert paging.total({"count": 5}) == 0


@pytest.mark.parametrize("size", [0, -1, True, 1.5])
def test_invalid_page_size_is_rejected(size):
    with pytest.raises(ValueError, match="batch_size"):
        DatasetPaging([{"FindBlob": {}}], 0, "FindBlob", size)


def test_paging_rejects_writes_and_cached_batches():
    with pytest.raises(ValueError, match="read-only"):
        DatasetPaging([{"AddBlob": {}}, {"FindBlob": {}}], 1, "FindBlob", 2)
    with pytest.raises(ValueError, match="Cached batch paging"):
        DatasetPaging([{"FindBlob": {"batch": {"batch_id": 1}}}],
                      0, "FindBlob", 2)


@pytest.mark.parametrize("position", [-1, 1, True, 0.0])
def test_dataset_command_index_must_be_zero_based(position):
    with pytest.raises(ValueError, match="zero-based"):
        ApertureDBTensorFlowDataset(
            client(), [{"FindBlob": {}}], command_idx=position)


def test_dataset_constructor_and_fetch_use_offset_pages():
    db = client()
    replies = [
        (0, [{"FindBlob": {"status": 0, "count": 4}}], []),
        (0, [{"FindBlob": {"status": 0, "entities": [{"label": 2}, {"label": 3}]}}], [
         b"two", b"three"]),
    ]
    with patch("aperturedb.TensorFlowDataset.execute_query", side_effect=replies) as run:
        dataset = ApertureDBTensorFlowDataset(db, [{"FindBlob": {"with_class": "Data"}}],
                                              label_prop="label", batch_size=2)
        dataset.get_batch(2)
    assert dataset.total_elements == 4
    assert dataset.batch_start == 2 and dataset.batch_end == 4
    assert dataset.batch_blobs == [
        b"two", b"three"] and dataset.batch_labels == [2, 3]
    body = run.call_args.kwargs["query"][0]["FindBlob"]
    assert "batch" not in body
    assert body["offset"] == 2 and body["limit"] == 2


def test_dataset_never_replays_a_failed_query():
    db = client()
    with patch("aperturedb.TensorFlowDataset.execute_query", side_effect=[
        (0, [{"FindBlob": {"status": 0, "count": 2}}], []),
        ConnectionError("response interrupted"),
    ]) as run:
        dataset = ApertureDBTensorFlowDataset(
            db, [{"FindBlob": {"with_class": "Data"}}])
        with pytest.raises(ConnectionError, match="interrupted"):
            dataset.get_batch(0)
    assert run.call_count == 2 and db.clone.call_count == 1


def test_forked_worker_clones_before_its_first_query():
    db = client()
    with patch("aperturedb.TensorFlowDataset.execute_query", side_effect=[
        (0, [{"FindBlob": {"status": 0, "count": 1}}], []),
        (0, [{"FindBlob": {"status": 0, "entities": [{}]}}], [b"one"]),
    ]):
        dataset = ApertureDBTensorFlowDataset(
            db, [{"FindBlob": {"with_class": "Data"}}])
        with patch("aperturedb.TensorFlowDataset.os.getpid", return_value=dataset._owner_pid + 1):
            dataset.get_batch(0)
    assert db.clone.call_count == 1
    assert dataset.client is not db
    assert dataset.client.config is db.config
    assert dataset.client.shared_data is not db.shared_data

import time
import logging

import pytest
import tensorflow as tf
from aperturedb.TensorFlowDataset import ApertureDBTensorFlowDataset

logger = logging.getLogger(__name__)


class TestTfDatasets():
    def validate_dataset(self, dataset: tf.data.Dataset, expected_length):
        start = time.time()

        count = 0
        # Iterate over dataset.
        for data, label in dataset:
            if data.dtype == tf.string:
                size = tf.strings.length(data).numpy()
            else:
                size = tf.size(data).numpy()
            if size == 0:
                logger.error("Empty data?")
                assert False
            count += 1
        assert count == expected_length

        time_taken = time.time() - start
        if time_taken != 0:
            logger.info(f"Throughput (imgs/s): {expected_length / time_taken}")

    def test_nativeConstraints(self, db, dataset_image_count):
        query = [{
            "FindImage": {
                "with_class": "DatasetImage",
                "constraints": ["$age", ">=", 0],
                "operations": [
                    {
                        "type": "resize",
                        "width": 16,
                        "height": 16
                    }
                ],
                "results": {
                    "list": ["license"]
                }
            }
        }]

        dataset_wrapper = ApertureDBTensorFlowDataset(
            db, query, label_prop="license")
        dataset = dataset_wrapper.get_dataset()

        self.validate_dataset(dataset, dataset_image_count)

    def test_batchedDataset(self, db, dataset_image_count):
        len_limit = dataset_image_count
        query = [{
            "FindImage": {
                "with_class": "DatasetImage",
                "constraints": ["$age", ">=", 0],
                "operations": [
                    {
                        "type": "resize",
                        "width": 16,
                        "height": 16
                    }
                ],
                "limit": len_limit,
                "results": {
                    "list": ["license"]
                }
            }
        }]

        dataset_wrapper = ApertureDBTensorFlowDataset(
            db, query, label_prop="license")
        dataset = dataset_wrapper.get_dataset()
        # Test batched dataset
        batched_dataset = dataset.batch(10).prefetch(tf.data.AUTOTUNE)

        start = time.time()
        count = 0
        for data, labels in batched_dataset:
            count += tf.shape(data)[0].numpy()
        assert count == len_limit

        time_taken = time.time() - start
        if time_taken != 0:
            logger.info(f"Throughput (imgs/s): {len_limit / time_taken}")

    @pytest.mark.parametrize("label,expected_dtype", [(42, tf.int32), (3.14, tf.float32)])
    def test_dynamic_label_dtype(self, label, expected_dtype):
        from unittest.mock import patch

        class DummyClient:
            def clone(self):
                return self

            def get_last_response_str(self):
                return ""

        query = [{"FindImage": {"results": {"list": ["prop"]}}}]

        replies = [
            (0, [{"FindImage": {"status": 0, "count": 1}}], []),
            (0, [{"FindImage": {"status": 0, "entities": [{"prop": label}]}}], []),
        ]
        with patch('aperturedb.TensorFlowDataset.execute_query', side_effect=replies):
            dataset_wrapper = ApertureDBTensorFlowDataset(
                DummyClient(), query, label_prop="prop")
            dataset = dataset_wrapper.get_dataset()
            assert dataset.element_spec[1].dtype == expected_dtype

    def test_findBlob(self, db, dataset_blob_labels):
        query = [{
            "FindBlob": {
                "with_class": "DatasetBlob"
            }
        }]

        dataset_wrapper = ApertureDBTensorFlowDataset(
            db, query, label_prop="license")
        dataset = dataset_wrapper.get_dataset()

        actual = {}
        for blob, label in dataset:
            assert label.dtype == tf.int32
            actual[blob.numpy()] = label.numpy()
        assert actual == dataset_blob_labels

    def test_findVideo_mocked(self):
        from unittest.mock import patch
        import tensorflow as tf

        class DummyClient:
            def clone(self):
                return self

            def get_last_response_str(self):
                return ""

        query = [{"FindVideo": {"results": {"list": ["prop"]}}}]

        entities = [{"FindVideo": {"status": 0, "entities": [{"prop": 1}]}}]
        replies = [
            (0, [{"FindVideo": {"status": 0, "count": 1}}], []),
            (0, entities, []),
            (0, entities, [b"mock_video_bytes"]),
        ]
        with patch('aperturedb.TensorFlowDataset.execute_query', side_effect=replies):
            dataset_wrapper = ApertureDBTensorFlowDataset(
                DummyClient(), query, label_prop="prop")
            dataset = dataset_wrapper.get_dataset()

            assert dataset.element_spec[1].dtype == tf.int32
            assert dataset.element_spec[0].dtype == tf.string

            count = 0
            for data, label in dataset:
                assert isinstance(data.numpy(), bytes)
                assert data.numpy() == b"mock_video_bytes"
                assert label.numpy() == 1
                count += 1
            assert count == 1

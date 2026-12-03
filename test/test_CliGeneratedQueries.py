"""Offline CLI query and CSV generation for the ApertureDB 1.0 API."""
import copy
import csv
import os
from pathlib import Path
import struct
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from aperturedb.cli import ingest
from aperturedb.ConnectionDataCSV import ConnectionDataCSV


class CliGeneratedQueries(unittest.TestCase):
    def test_croissant_generation_does_not_open_a_connection(self):
        record = SimpleNamespace(name="Records", uuid="records")
        dataset = SimpleNamespace(metadata=SimpleNamespace(record_sets=[record]),
                                  records=lambda **kw: iter([{"id": 1}]))
        persist = Mock(return_value=([], []))
        records = Mock(return_value=[([], [])])
        modules = {"mlcroissant": SimpleNamespace(Dataset=lambda _: dataset),
                   "aperturedb.MLCroissant": SimpleNamespace(
                       persist_metadata=persist, MLCroissantRecordSet=records)}
        with patch.dict(sys.modules, modules), patch.object(ingest, "_process_data"), \
                patch("aperturedb.CommonLibrary.create_connector",
                      side_effect=AssertionError("Generation opened a DB")):
            ingest.from_croissant("test://dataset", debug=False)
        persist.assert_called_once_with(dataset, "test://dataset")
        self.assertEqual(records.call_args.kwargs["uuid"], "records")

    def test_offline_embedding_csvs_emit_loadable_typed_endpoints_without_a_database(self):
        import numpy as np
        payload = struct.pack("2f", 1., 2.)

        class Properties:
            def __init__(self, data, **kwargs):
                self.data = data

            def __len__(self):
                return len(self.data)

            def __getitem__(self, index):
                commands, blobs = copy.deepcopy(self.data[index])
                commands[0]["AddImage"].setdefault("properties", {})[
                    "adb_image_sha256"] = "sha256"
                return commands, blobs

        class Embedding(Properties):
            def __init__(self, data, **kwargs):
                super().__init__(data)
                self.search_set_name = kwargs["search_set_name"]
                self._descriptorset_initialized = False

            def __getitem__(self, index):
                assert self._descriptorset_initialized, "Offline generation must not create an index"
                commands, blobs = super().__getitem__(index)
                commands.append({"AddDescriptor": {
                    "class": self.search_set_name}})
                return commands, blobs + [payload]

        original = Path.cwd()
        try:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                os.chdir(root)
                # The custom pipeline only needs raw bytes, never an ML model.
                (root / "image.bin").write_bytes(b"image")
                (root / "images.csv").write_text("filename\n" +
                                                 str(root / "image.bin") + "\n")
                with patch.object(ingest, "_create_pipeline", return_value=[Properties, Embedding]), \
                        patch("aperturedb.CommonLibrary.create_connector", side_effect=AssertionError("Offline generation opened a DB")):
                    ingest.generate_embedding_csv_from_image_csv(str(root / "images.csv"), "Vectors",
                                                                 user_transformer=["fake_embedding"], class_name="Photos")
                csv_path = root / "images.csv_fake_embedding_connection.adb.csv"
                with csv_path.open() as source:
                    rows = list(csv.DictReader(source))
                self.assertEqual(list(rows[0]), [
                    "ConnectionClass", "image:Photos@adb_image_sha256", "descriptor:Vectors@id"])
                values = np.load(root / "images.csv_fake_embedding.npy")
                np.testing.assert_array_equal(values, [[1., 2.]])
                commands, _ = ConnectionDataCSV(str(csv_path))[0]
                self.assertEqual(
                    commands[0]["FindImage"]["with_class"], "Photos")
                self.assertEqual(
                    commands[1]["FindDescriptor"]["with_class"], "Vectors")
        finally:
            os.chdir(original)

    def test_csv_generation_rejects_missing_configuration_before_loading_data(self):
        for options in [{}, {"user_transformer": ["fake"]}, {"class_name": "Photos"}]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                ingest.generate_embedding_csv_from_image_csv(
                    "missing.csv", "Vectors", **options)

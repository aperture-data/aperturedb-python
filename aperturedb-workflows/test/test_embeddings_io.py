"""Vector index metadata helpers, without models or a database."""
import importlib.util
from importlib.resources import files
from pathlib import Path
from unittest.mock import Mock, patch

import pytest


def load_vector_io():
    # Load the file directly: the embeddings package imports torch.
    path = Path(str(files("aperturedb_workflows"))) / \
        "embeddings/aperturedb_io.py"
    spec = importlib.util.spec_from_file_location("vector_io", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_embedding_index_preserves_metadata_and_validates_before_sending():
    module = load_vector_io()
    client = Mock(protocol_version=4)
    with patch.object(module, "_execute") as execute:
        for name, dimensions, engine in (("_Reserved", 2, "HNSW"),
                                         ("Faces", 0, "HNSW"),
                                         ("Faces", 2, "unknown")):
            with pytest.raises(ValueError):
                module.add_descriptor_set(
                    client, name, "CS", dimensions, engine)
        execute.assert_not_called()
        module.add_descriptor_set(
            client, "Faces", "CS", 2, "HNSW", {"tag": "first"})
        execute.assert_called_once_with(client, [{"CreateIndex": {
            "target": "descriptor", "class": "Faces", "property": "_blob",
            "kind": "hnsw", "params": {"dimensions": 2, "metric": "CS"},
            "metadata": {"tag": "first"}}}])


def test_embedding_metadata_updates_only_the_selected_kind():
    module = load_vector_io()
    client = Mock()
    indexes = [{"kind": "flat", "params": {"metric": ["IP"]}, "metadata": {"tag": "exact"}},
               {"kind": "hnsw", "params": {"metric": ["L2"]}, "metadata": {"tag": "graph"}}]
    with patch.object(module, "Utils") as utils, patch.object(module, "_execute") as execute:
        utils.return_value.get_vector_indexes.return_value = indexes
        assert module.find_descriptor_set(client, "Images")["tag"] == "exact"
        module.update_descriptor_set(
            client, "Images", {"model": "example"}, engine="HNSW")
        update = execute.call_args.args[1][0]["AlterIndex"]
        assert update["kind"] == "hnsw"
        assert update["metadata"] == {"tag": "graph", "model": "example"}


def test_embedding_metadata_on_server_020_is_shared_by_the_set():
    module = load_vector_io()
    client = Mock(protocol_version=1)
    properties = {"embeddings_model": "example", "embeddings_pretrained": None}
    with patch.object(module, "Utils") as utils, patch.object(module, "_execute") as execute:
        module.add_descriptor_set(
            client, "Images", "CS", 32, "HNSW", properties)
        execute.assert_called_once_with(client, [{"AddDescriptorSet": {
            "name": "Images", "engines": {"hnsw": {}}, "dimensions": 32, "metric": "CS",
            "properties": {"embeddings_model": "example"}}}])
        utils.return_value.get_vector_indexes.return_value = [
            {"kind": "hnsw", "params": {"metric": "CS"}, "metadata": properties}]
        execute.return_value = [
            {"UpdateDescriptorSet": {"status": 0, "count": 1}}]
        module.update_descriptor_set(client, "Images", {
                                     "tag": "updated", "embeddings_pretrained": None}, engine="HNSW")
        execute.assert_called_with(client, [{"UpdateDescriptorSet": {
            "with_name": "Images", "properties": {"tag": "updated"}, "remove_props": ["embeddings_pretrained"]}}])
        execute.return_value[0]["UpdateDescriptorSet"]["count"] = 0
        with pytest.raises(ValueError, match="No descriptor set"):
            module.update_descriptor_set(client, "Images", {"tag": "updated"})


def test_disabled_index_metadata_is_available_for_updates_but_not_search():
    module = load_vector_io()
    client = Mock()
    indexes = [{"kind": "flat", "disabled": True, "params": {"metric": ["IP"]},
                "metadata": {"tag": "paused"}},
               {"kind": "hnsw", "disabled": False, "params": {"metric": ["CS"]},
                "metadata": {"tag": "live"}}]
    with patch.object(module, "Utils") as utils, patch.object(module, "_execute") as execute:
        utils.return_value.get_vector_indexes.return_value = indexes
        assert module.find_descriptor_set(client, "Images")["tag"] == "live"
        assert module.find_descriptor_set(client, "Images", "Flat") is None
        assert module.find_descriptor_set(
            client, "Images", include_disabled=True)["tag"] == "live"
        module.update_descriptor_set(
            client, "Images", {"model": "example"}, engine="Flat")
        execute.assert_called_once_with(client, [{"AlterIndex": {
            "target": "descriptor", "class": "Images", "property": "_blob",
            "kind": "flat", "metadata": {"tag": "paused", "model": "example"}}}])


def test_ingestion_reuses_a_disabled_index_and_checks_its_model_before_adding_an_engine():
    pytest.importorskip("torch")
    from aperturedb_workflows.embeddings import Embedder, aperturedb_io

    client = Mock()
    index = {"kind": "hnsw", "disabled": True, "params": {"metric": ["CS"]},
             "metadata": {"embeddings_provider": "clip", "embeddings_model": "ViT-B/32",
                          "embeddings_pretrained": "openai"}}
    with patch.object(aperturedb_io, "Utils") as utils, patch.object(aperturedb_io, "_execute") as execute, \
            patch.object(Embedder, "_load_model"):
        utils.return_value.get_vector_indexes.return_value = [index]
        embedder = Embedder.from_new_descriptor_set(
            client, "Images", provider="clip", model_name="ViT-B/32", device="cpu")
        assert embedder.descriptor_set == "Images"
        with pytest.raises(ValueError, match="Model name mismatch"):
            Embedder.from_new_descriptor_set(
                client, "Images", provider="clip", model_name="other", engine="Flat")
        execute.assert_not_called()

"""Read and manage embedding metadata on the connected server."""
from typing import Optional

from aperturedb.CommonLibrary import execute_query
from aperturedb.Connector import Connector
from aperturedb.DescriptorEngines import engines_object
from aperturedb.ServerCompatibility import is_legacy, preferred_vector_index, vector_index_commands
from aperturedb.Utils import Utils


def _execute(client, query):
    _, response, _ = execute_query(client, query, raise_on_error=True)
    return response


def _descriptor_index(client: Connector, descriptor_set: str, engine: Optional[str], *,
                      include_disabled: bool):
    indexes = Utils(client).get_vector_indexes(descriptor_set)
    return preferred_vector_index(indexes, engine, include_disabled=include_disabled)


def find_descriptor_set(client: Connector, descriptor_set: str,
                        engine: Optional[str] = None, *,
                        include_disabled: bool = False) -> Optional[dict]:
    """Read model metadata for search or inspect a stored definition during ingestion."""
    index = _descriptor_index(client, descriptor_set, engine,
                              include_disabled=include_disabled)
    if index is None:
        return None
    metadata = dict(index.get("metadata") or {})
    for name in ("embeddings_provider", "embeddings_model", "embeddings_pretrained",
                 "embeddings_fingerprint"):
        metadata.setdefault(name, None)
    return metadata


def _set_properties(metadata):
    """Omit unset values so the shared descriptor-set schema can infer their type later."""
    return {key: {"_json": value} if isinstance(value, (dict, list)) else value
            for key, value in metadata.items() if value is not None}


def add_descriptor_set(client: Connector, descriptor_set: str, metric: str,
                       dimensions: int, engine: str,
                       properties: Optional[dict] = None) -> None:
    """Create a search space and store the embedding model's metadata."""
    legacy = is_legacy(client)
    metadata = properties or {}
    _execute(client, vector_index_commands(
        descriptor_set, dimensions, metric, engines_object([engine]),
        _set_properties(metadata) if legacy else metadata, legacy=legacy))


def update_descriptor_set(client: Connector, descriptor_set: str,
                          properties: dict, engine: Optional[str] = None) -> None:
    """Merge metadata without dropping fingerprint/model fields."""
    index = _descriptor_index(
        client, descriptor_set, engine, include_disabled=True)
    if index is None:
        raise ValueError(f"No vector index for {descriptor_set}")
    if is_legacy(client):
        # Engines on one descriptor set share properties. Only update the supplied fields.
        changes = {"with_name": descriptor_set,
                   "properties": _set_properties(properties)}
        removed = [key for key, value in properties.items() if value is None]
        if removed:
            changes["remove_props"] = removed
        response = _execute(client, [{"UpdateDescriptorSet": changes}])
        if response[0]["UpdateDescriptorSet"]["count"] != 1:
            raise ValueError(f"No descriptor set for {descriptor_set}")
        return
    metadata = {**index.get("metadata", {}), **properties}
    _execute(client, [{"AlterIndex": {
        "target": "descriptor", "class": descriptor_set,
        "property": "_blob", "kind": index["kind"], "metadata": metadata}}])


def delete_descriptor_set(client: Connector, descriptor_set: str) -> None:
    """Remove the search space and its descriptors."""
    if not Utils(client).remove_descriptorset(descriptor_set):
        raise RuntimeError(
            f"Could not remove descriptor class {descriptor_set}")
